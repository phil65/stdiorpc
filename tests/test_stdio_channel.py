"""Tests for Layer 1: StdioChannel (NDJSON, Content-Length, stderr, wire tap, orphan kill)."""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import pytest
from stdiorpc import (
    ChannelClosedError,
    Framing,
    StdioChannel,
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


def test_windows_batch_detector() -> None:
    assert is_windows_batch_path(r"C:\npm\claude.cmd")
    assert is_windows_batch_path("foo.BAT. ")
    assert not is_windows_batch_path("/usr/bin/claude")
