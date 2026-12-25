"""Tests for Layer 1: StdioChannel (NDJSON, Content-Length, stderr, wire tap, orphan kill)."""

from __future__ import annotations

import asyncio
import errno
import gc
import json
import os
import signal
import sys
from pathlib import Path

import pytest
from stdiorpc import (
    ChannelClosedError,
    FlushTimeoutError,
    Framing,
    JsonRpcChannel,
    StdioChannel,
    StdioError,
    is_windows_batch_path,
)


async def test_ndjson_echo_batch_and_wire_recorder(tmp_path: Path) -> None:
    tap = tmp_path / "wire.jsonl"
    echo = "import sys\nfor line in sys.stdin:\n sys.stdout.write(line); sys.stdout.flush()"
    async with StdioChannel.spawn(
        [sys.executable, "-u", "-c", echo],
        framing=Framing.NDJSON,
        record_path=tap,
    ) as ch:
        assert ch.pid is not None
        for i in range(250):
            ch.send_nowait(f'{{"seq":{i}}}'.encode())
        await ch.flush()

        received: list[int] = []
        while len(received) < 250:
            batch = await ch.recv_batch(64)
            assert batch
            for frame in batch:
                received.append(json.loads(frame)["seq"])

        assert received == list(range(250))
        stats = ch.stats
        assert stats.frames_in == 250
        assert stats.frames_out == 250
        assert stats.write_batches <= 250

    lines = tap.read_text().splitlines()
    assert len(lines) == 500
    assert json.loads(lines[0])["dir"] in ("in", "out")


async def test_leaving_async_for_keeps_the_frames_not_yet_seen() -> None:
    script = "import os; os.write(1, b''.join(b'{\"n\":%d}\\n' % n for n in range(5)))"
    async with StdioChannel.spawn([sys.executable, "-c", script]) as ch:
        while ch.stats.frames_in < 5:
            await asyncio.sleep(0.01)
        async for frame in ch:
            assert frame == b'{"n":0}'
            break
        assert await ch.recv() == b'{"n":1}'
        assert [frame async for frame in ch] == [b'{"n":2}', b'{"n":3}', b'{"n":4}']


async def test_wire_recorder_writes_one_valid_json_line_per_frame(tmp_path: Path) -> None:
    """Pretty-printed (multi-line) and invalid JSON must not break the JSONL tap."""
    tap = tmp_path / "wire.jsonl"
    pretty = json.dumps({"jsonrpc": "2.0", "method": "x", "params": {"a": 1}}, indent=2)
    script = (
        "import sys\n"
        f"b = {pretty!r}.encode()\n"
        "sys.stdout.buffer.write(b'Content-Length: %d\\r\\n\\r\\n' % len(b) + b)\n"
        "sys.stdout.buffer.write(b'Content-Length: 9\\r\\n\\r\\n{not json')\n"
        "sys.stdout.flush()\n"
    )
    async with StdioChannel.spawn(
        [sys.executable, "-c", script], framing=Framing.CONTENT_LENGTH, record_path=tap
    ) as ch:
        ch.send_nowait(b'{\n  "pretty": true\n}')
        await ch.flush()
        frames = [frame async for frame in ch]
    assert frames == [pretty.encode(), b"{not json"]

    records = [json.loads(line) for line in tap.read_text().splitlines()]
    assert [r["msg"] for r in records if r["dir"] == "out"] == [{"pretty": True}]
    assert [r["msg"] for r in records if r["dir"] == "in"] == [json.loads(pretty), "{not json"]


async def test_ndjson_skips_stray_stdout_oversized_and_bad_utf8() -> None:
    script = (
        "import sys\n"
        "out = sys.stdout.buffer\n"
        "out.write(b'Starting CLI v1.2.3...\\n')\n"
        "out.write(b'\\xff\\xfe invalid utf8\\n')\n"
        "out.write(b'{\"huge\":\"' + b'x' * 300 + b'\"}\\n')\n"
        "out.write(b'{\"ok\":true}\\n')\n"
        "out.flush()\n"
    )
    skipped: list[tuple[str, bytes]] = []
    async with StdioChannel.spawn(
        [sys.executable, "-c", script],
        max_frame_bytes=128,
        skip_non_json=True,
        on_skipped=lambda reason, preview: skipped.append((reason, preview)),
    ) as ch:
        frames = [frame async for frame in ch]

    assert frames == [b'{"ok":true}']
    reasons = [r for r, _ in skipped]
    assert reasons == ["non_json", "invalid_utf8", "oversized"]


async def test_content_length_framing_roundtrip() -> None:
    script = (
        "import sys\n"
        "buf = sys.stdin.buffer\n"
        "out = sys.stdout.buffer\n"
        "while True:\n"
        "    hdr = b''\n"
        "    while not hdr.endswith(b'\\r\\n\\r\\n'):\n"
        "        b = buf.read(1)\n"
        "        if not b: sys.exit(0)\n"
        "        hdr += b\n"
        "    n = int(hdr.decode().split(':')[1].strip())\n"
        "    body = buf.read(n)\n"
        "    out.write(f'Content-Length: {len(body)}\\r\\n\\r\\n'.encode() + body)\n"
        "    out.flush()\n"
    )
    async with StdioChannel.spawn(
        [sys.executable, "-u", "-c", script],
        framing=Framing.CONTENT_LENGTH,
    ) as ch:
        payloads = [b'{"jsonrpc":"2.0","id":1,"method":"hover"}', b'{"a":"\\u00e4\\u00f6\\u00fc"}']
        for p in payloads:
            ch.send_nowait(p)
        await ch.flush()

        got = [await ch.recv(), await ch.recv()]
        assert got == payloads


async def test_content_length_resyncs_after_stray_stdout_text() -> None:
    """A server printing a log line to stdout must not desync every later frame."""
    script = (
        "import sys\n"
        "w = sys.stdout.buffer\n"
        "w.write(b'Starting language server...\\n')\n"
        "for i in range(3):\n"
        "    b = b'{\"i\":%d}' % i\n"
        "    w.write(b'Content-Length: %d\\r\\n\\r\\n' % len(b) + b)\n"
        "w.flush()\n"
    )
    async with StdioChannel.spawn(
        [sys.executable, "-c", script], framing=Framing.CONTENT_LENGTH
    ) as ch:
        frames = [frame async for frame in ch]
    assert frames == [b'{"i":0}', b'{"i":1}', b'{"i":2}']


async def test_large_frame_beyond_64kb_asyncio_limit() -> None:
    big = json.dumps({"blob": "A" * 512_000}).encode()
    echo = (
        "import sys\n"
        "for line in sys.stdin.buffer:\n"
        " sys.stdout.buffer.write(line); sys.stdout.buffer.flush()"
    )
    async with StdioChannel.spawn([sys.executable, "-u", "-c", echo]) as ch:
        ch.send_nowait(big)
        await ch.flush()
        got = await ch.recv()
        assert got == big


async def test_stderr_tail_and_live_callback_on_nonzero_exit() -> None:
    stderr_seen: list[str] = []
    script = (
        "import sys\n"
        "for i in range(5):\n"
        "    print(f'warn-{i}', file=sys.stderr, flush=True)\n"
        "sys.exit(42)\n"
    )
    async with StdioChannel.spawn(
        [sys.executable, "-c", script],
        stderr_tail_lines=3,
        on_stderr=stderr_seen.append,
    ) as ch:
        assert await ch.recv() is None
        code = await ch.wait_closed()

    assert code == 42
    assert ch.returncode == 42
    assert ch.stderr_tail == ["warn-2", "warn-3", "warn-4"]
    assert stderr_seen == ["warn-0", "warn-1", "warn-2", "warn-3", "warn-4"]


@pytest.mark.skipif(sys.platform == "win32", reason="Unix raw pipe fd API")
async def test_from_fds_pipe_pair() -> None:
    a_r, b_w = os.pipe()
    b_r, a_w = os.pipe()
    try:
        async with (
            StdioChannel.from_fds(a_r, a_w) as left,
            StdioChannel.from_fds(b_r, b_w) as right,
        ):
            # Close caller copies so channel EOF propagates cleanly on close
            os.close(a_r)
            os.close(a_w)
            os.close(b_r)
            os.close(b_w)
            a_r = a_w = b_r = b_w = -1

            left.send_nowait(b'{"hello":"right"}')
            await left.flush()
            assert await right.recv() == b'{"hello":"right"}'

            right.send_nowait(b'{"hello":"left"}')
            await right.flush()
            assert await left.recv() == b'{"hello":"left"}'
    finally:
        for fd in (a_r, a_w, b_r, b_w):
            if fd >= 0:
                os.close(fd)


async def test_send_after_close_raises_channel_closed() -> None:
    ch = StdioChannel.spawn([sys.executable, "-c", "import time; time.sleep(10)"])
    await ch.close(terminate_timeout=0.5)
    with pytest.raises(ChannelClosedError):
        ch.send_nowait(b'{"late":true}')


@pytest.mark.skipif(sys.platform == "win32", reason="Unix raw pipe fd API")
@pytest.mark.parametrize("channel_cls", [StdioChannel, JsonRpcChannel])
async def test_flush_timeout_leaves_the_channel_open(
    channel_cls: type[StdioChannel | JsonRpcChannel],
) -> None:
    in_r, in_w = os.pipe()
    out_r, out_w = os.pipe()
    ch = channel_cls.from_fds(in_r, out_w)
    os.close(in_r)
    os.close(out_w)
    with open(in_w, "wb"), open(out_r, "rb") as peer:
        payload = json.dumps("x" * 1_000_000)  # more than fits into the pipe
        if isinstance(ch, StdioChannel):
            with pytest.raises(FlushTimeoutError):
                await ch.send(payload, flush=True, timeout=0.05)
        else:
            ch.notify("big", payload)
        with pytest.raises(FlushTimeoutError) as exc_info:
            await ch.flush(timeout=0.05)
        assert isinstance(exc_info.value, StdioError)
        assert isinstance(exc_info.value, TimeoutError)
        assert not isinstance(exc_info.value, ChannelClosedError)
        assert not ch.closed
        assert ch.is_writable

        # What was queued arrives once the peer reads again.
        line = asyncio.create_task(asyncio.to_thread(peer.readline))
        await ch.flush()
        assert payload.encode() in await line
        await ch.close()
        assert await asyncio.to_thread(peer.read) == b""


@pytest.mark.skipif(sys.platform == "win32", reason="Unix raw pipe fd API")
async def test_flush_on_a_broken_pipe_raises_channel_closed() -> None:
    in_r, in_w = os.pipe()
    out_r, out_w = os.pipe()
    ch = StdioChannel.from_fds(in_r, out_w)
    for fd in (in_r, in_w, out_r, out_w):
        os.close(fd)
    with pytest.raises(ChannelClosedError):
        await ch.send(b"{}", flush=True)
    await ch.close()


def test_windows_batch_detector() -> None:
    assert is_windows_batch_path(r"C:\npm\claude.cmd")
    assert is_windows_batch_path("foo.BAT. ")
    assert not is_windows_batch_path("/usr/bin/claude")


async def test_end_input_half_close_reads_output_after_stdin_eof() -> None:
    script = (
        "import sys\n"
        "lines = sys.stdin.read().splitlines()\n"
        "print('{\"count\":' + str(len(lines)) + '}', flush=True)\n"
    )
    async with StdioChannel.spawn([sys.executable, "-c", script]) as ch:
        assert ch.is_writable
        assert not ch.stdin_closed
        ch.send_nowait(b'{"a":1}')
        ch.send_nowait(b'{"a":2}')
        ch.end_input()
        assert ch.stdin_closed
        assert not ch.is_writable
        assert await ch.recv() == b'{"count":2}'


async def test_on_stderr_receives_all_250_lines_without_polling_recv() -> None:
    seen: list[str] = []
    script = (
        "import sys\n"
        "for i in range(250):\n"
        "    print(f'line-{i}', file=sys.stderr, flush=True)\n"
    )
    async with StdioChannel.spawn(
        [sys.executable, "-c", script],
        stderr_tail_lines=250,
        on_stderr=seen.append,
    ) as ch:
        await ch.wait(timeout=5.0)
        await ch.close()
    assert len(seen) == 250
    assert seen[0] == "line-0"
    assert seen[-1] == "line-249"


async def test_stderr_splits_bare_cr_and_preserves_over_64kb_lines() -> None:
    seen: list[str] = []
    script = (
        "import sys\n"
        "err = sys.stderr.buffer\n"
        "err.write(b'progress 0\\rprogress 1\\rdone\\n')\n"
        "for _ in range(30):\n"
        "    err.write(b'X' * 5000)\n"
        "err.flush()\n"
    )
    async with StdioChannel.spawn(
        [sys.executable, "-c", script],
        stderr_tail_lines=50,
        on_stderr=seen.append,
    ) as ch:
        await ch.wait(timeout=5.0)
        await ch.close()

    assert seen[:3] == ["progress 0", "progress 1", "done"]
    x_bytes = sum(len(s) for s in seen[3:])
    assert x_bytes == 150_000


async def test_missing_binary_raises_file_not_found_error() -> None:
    with pytest.raises(FileNotFoundError) as exc_info:
        StdioChannel.spawn(["/definitely/does/not/exist/stdiorpc-bin"])
    if sys.platform == "win32":
        # Win32 ERROR_FILE_NOT_FOUND (2) or ERROR_PATH_NOT_FOUND (3)
        assert exc_info.value.errno in (errno.ENOENT, 3)
    else:
        assert exc_info.value.errno == errno.ENOENT


async def test_wait_catches_delayed_exit_code_after_stdout_eof() -> None:
    script = "import os, sys, time\nos.close(1)\ntime.sleep(0.45)\nsys.exit(42)\n"
    async with StdioChannel.spawn([sys.executable, "-c", script]) as ch:
        assert await ch.recv() is None
        code = await ch.wait(timeout=3.0)
    assert code == 42
    assert ch.returncode == 42


async def test_signal_killed_child_reports_negative_signal() -> None:
    ch = StdioChannel.spawn([sys.executable, "-c", "import time; time.sleep(10)"])
    code = await ch.close(graceful_timeout=0.05, terminate_timeout=1.0)
    if sys.platform == "win32":
        assert code is not None and code != 0
    else:
        assert code == -signal.SIGTERM
    assert ch.returncode == code


async def test_every_close_call_returns_the_exit_code() -> None:
    ch = StdioChannel.spawn([sys.executable, "-c", "import time; time.sleep(30)"])
    cancelled = asyncio.create_task(ch.close(graceful_timeout=0.05))
    first = asyncio.create_task(ch.close())
    await asyncio.sleep(0)
    cancelled.cancel()
    code = await asyncio.wait_for(ch.close(), timeout=10.0)
    assert code is not None and code != 0
    assert await first == code
    assert await ch.close() == ch.returncode == code
    assert cancelled.cancelled()


@pytest.mark.parametrize("channel_type", [StdioChannel, JsonRpcChannel])
def test_close_after_the_loop_of_the_channel_was_closed(
    channel_type: type[StdioChannel | JsonRpcChannel],
) -> None:
    async def spawn() -> StdioChannel | JsonRpcChannel:
        return channel_type.spawn([sys.executable, "-c", "import time; time.sleep(30)"])

    ch = asyncio.run(spawn())
    code = asyncio.run(asyncio.wait_for(ch.close(graceful_timeout=0.05), timeout=10.0))
    assert code is not None and code != 0
    assert ch.returncode == code
    assert asyncio.run(asyncio.wait_for(ch.close(), timeout=10.0)) == code


async def test_env_none_removes_inherited_var(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STDIORPC_STRIP_ME", "secret")
    script = "import json, os; print(json.dumps({'val': os.environ.get('STDIORPC_STRIP_ME')}))"
    async with StdioChannel.spawn(
        [sys.executable, "-c", script],
        env={"STDIORPC_STRIP_ME": None},
    ) as ch:
        frame = await ch.recv()
    assert frame == b'{"val": null}'



def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


@pytest.mark.skipif(sys.platform == "win32", reason="checks the pid with os.kill(pid, 0)")
@pytest.mark.parametrize("channel_cls", [StdioChannel, JsonRpcChannel])
async def test_unreferenced_unclosed_channel_terminates_its_child(
    channel_cls: type[StdioChannel | JsonRpcChannel],
) -> None:
    """Dropping a channel without `close()` must not leak the child (no Rust<->Python cycle)."""
    ch = channel_cls.spawn([sys.executable, "-c", "import time; time.sleep(30)"])
    pid = ch.pid
    assert pid is not None
    del ch
    gc.collect()
    for _ in range(60):
        if not _pid_alive(pid):
            break
        await asyncio.sleep(0.05)
    alive = _pid_alive(pid)
    if alive:
        os.kill(pid, signal.SIGKILL)
    assert not alive


@pytest.mark.skipif(sys.platform == "win32", reason="uses sh and a background job")
async def test_wait_returns_when_child_exits_while_grandchild_holds_stdout() -> None:
    """`wait()` follows the child's exit, like asyncio, not the end of its stdout pipe."""
    ch = StdioChannel.spawn(["sh", "-c", "sleep 2 & exit 3"])
    try:
        assert await ch.wait(timeout=1.5) == 3
        assert ch.returncode == 3
    finally:
        await ch.close()


@pytest.mark.skipif(sys.platform == "win32", reason="os.fork() is Unix-only")
def test_opening_channel_after_fork_raises_instead_of_hanging() -> None:
    """Issue #26: after fork(), the shared I/O thread is gone; opening a channel must fail fast."""
    import subprocess
    import textwrap

    script = textwrap.dedent(
        """
        import asyncio, os, sys, time, warnings
        from stdiorpc import StdioChannel

        warnings.simplefilter("ignore")

        async def use_spawn():
            async with StdioChannel.spawn([sys.executable, "-c", "print('{}')"]) as ch:
                return await ch.recv()

        async def use_fds():
            r, w = os.pipe()
            try:
                ch = StdioChannel.from_fds(r, w)
                await ch.close()
            finally:
                os.close(r)
                os.close(w)

        assert asyncio.run(use_spawn()) == b"{}"
        pid = os.fork()
        if pid == 0:
            ok = True
            for fn in (use_spawn, use_fds):
                try:
                    asyncio.run(fn())
                    ok = False
                except RuntimeError:
                    pass
                except Exception:
                    ok = False
            os._exit(0 if ok else 2)
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            done_pid, status = os.waitpid(pid, os.WNOHANG)
            if done_pid == pid:
                sys.exit(os.waitstatus_to_exitcode(status))
            time.sleep(0.02)
        os.kill(pid, 9)
        os.waitpid(pid, 0)
        sys.exit(99)
        """
    )
    proc = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, timeout=15
    )
    assert proc.returncode == 0, f"rc={proc.returncode} stderr={proc.stderr}"


async def test_stdio_callbacks_inherit_opening_context_vars() -> None:
    """Issue #25: on_stderr and on_skipped must see ContextVars set when the channel was opened."""
    from contextvars import ContextVar

    session_var: ContextVar[str] = ContextVar("stdio_session", default="<default>")
    seen_stderr: list[tuple[str, str]] = []
    seen_skipped: list[tuple[str, str]] = []

    script = (
        "import sys\n"
        "print('not-json', flush=True)\n"
        "print('err-line', file=sys.stderr, flush=True)\n"
        "print('{\"ok\":1}', flush=True)\n"
    )
    tok = session_var.set("alice")
    try:
        ch = StdioChannel.spawn(
            [sys.executable, "-c", script],
            on_stderr=lambda line: seen_stderr.append((line, session_var.get())),
            on_skipped=lambda reason, _p: seen_skipped.append((reason, session_var.get())),
        )
    finally:
        session_var.reset(tok)

    async with ch:
        assert await ch.recv() == b'{"ok":1}'
        await ch.wait(timeout=5.0)
    assert seen_stderr == [("err-line", "alice")]
    assert seen_skipped == [("non_json", "alice")]
