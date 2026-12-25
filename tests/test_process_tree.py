"""The child's whole process tree ends with the channel (process group / job object)."""

from __future__ import annotations

import asyncio
import gc
import json
import os
import signal
import subprocess
import sys
import textwrap
import time

import pytest
from stdiorpc import StdioChannel

POSIX = sys.platform != "win32"
posix_only = pytest.mark.skipif(not POSIX, reason="POSIX signals and process groups")

# The agent starts a grandchild, waits until it is ready, prints both pids and then:
# "eof" exits when stdin closes, "exit" exits at once, "hang" ignores stdin.
# argv: mode, agent ignores SIGTERM (0/1), grandchild ignores SIGTERM (0/1),
#       grandchild inherits the agent's stdout (0/1)
AGENT = textwrap.dedent(
    """
    import json, os, signal, subprocess, sys, time
    mode, ignore, gc_ignore, gc_stdout = sys.argv[1], *(a == "1" for a in sys.argv[2:5])
    if ignore:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
    code = "import signal, sys, time\\n"
    if gc_ignore:
        code += "signal.signal(signal.SIGTERM, signal.SIG_IGN)\\n"
    code += "sys.stderr.write('ready\\\\n'); sys.stderr.flush(); time.sleep(60)"
    gc = subprocess.Popen(
        [sys.executable, "-c", code],
        stdin=subprocess.DEVNULL,
        stdout=None if gc_stdout else subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )
    gc.stderr.readline()
    print(json.dumps({"pid": os.getpid(), "grandchild": gc.pid}), flush=True)
    if mode == "eof":
        sys.stdin.read()
    elif mode == "hang":
        while True:
            time.sleep(1)
    """
)


def _agent(mode: str, *, ignore: bool = False, gc_ignore: bool = False, gc_stdout: bool = False):
    flags = [str(int(f)) for f in (ignore, gc_ignore and POSIX, gc_stdout)]
    return [sys.executable, "-c", AGENT, mode, *flags]


def _pid_alive(pid: int) -> bool:
    if not POSIX:
        import ctypes

        kernel32 = ctypes.windll.kernel32  # type: ignore[attr-defined]
        handle = kernel32.OpenProcess(0x1000, False, pid)  # PROCESS_QUERY_LIMITED_INFORMATION
        if not handle:
            return False
        try:
            code = ctypes.c_ulong()
            kernel32.GetExitCodeProcess(handle, ctypes.byref(code))
            return code.value == 259  # STILL_ACTIVE
        finally:
            kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    try:  # a zombie waiting for init to reap it counts as gone
        with open(f"/proc/{pid}/stat") as f:
            return f.read().rsplit(")", 1)[1].split()[0] != "Z"
    except OSError:
        return True


def _alive_after(pids: list[int], timeout: float) -> list[int]:
    deadline = time.monotonic() + timeout
    while (alive := [p for p in pids if _pid_alive(p)]) and time.monotonic() < deadline:
        time.sleep(0.02)
    return alive


def _kill(pids: list[int]) -> None:
    for pid in pids:
        try:
            if POSIX:
                os.kill(pid, signal.SIGKILL)
            else:
                subprocess.run(["taskkill", "/F", "/PID", str(pid)], capture_output=True)
        except OSError:
            pass


async def _pids(ch: StdioChannel) -> list[int]:
    frame = await asyncio.wait_for(ch.recv(), 15)
    assert frame is not None
    info = json.loads(frame)
    return [info["pid"], info["grandchild"]]


async def test_close_stops_grandchild_after_agent_exits_on_stdin_eof() -> None:
    """The agent exits cleanly on stdin EOF, but what it started must not keep running."""
    ch = StdioChannel.spawn(_agent("eof"))
    pids = await _pids(ch)
    try:
        await ch.close(graceful_timeout=5.0, terminate_timeout=2.0)
        assert ch.returncode == 0  # the agent itself exited on its own
        assert _alive_after(pids, 0.5) == []
    finally:
        _kill(pids)


@posix_only
async def test_close_kills_a_tree_that_ignores_stdin_eof_and_sigterm() -> None:
    ch = StdioChannel.spawn(_agent("hang", ignore=True, gc_ignore=True))
    pids = await _pids(ch)
    try:
        start = time.monotonic()
        await ch.close(flush_timeout=0.2, graceful_timeout=0.2, terminate_timeout=0.5)
        elapsed = time.monotonic() - start
        assert ch.returncode == -signal.SIGKILL
        assert _alive_after(pids, 0.5) == []
        # One terminate window for the whole group, not one per escalation step.
        assert elapsed < 2.0
    finally:
        _kill(pids)


@posix_only
async def test_close_kills_grandchild_ignoring_sigterm_after_agent_obeys_it() -> None:
    """The agent dies of SIGTERM; its grandchild ignores it and must be SIGKILLed."""
    ch = StdioChannel.spawn(_agent("hang", gc_ignore=True))
    pids = await _pids(ch)
    try:
        await ch.close(graceful_timeout=0.2, terminate_timeout=0.5)
        assert ch.returncode == -signal.SIGTERM
        assert _alive_after(pids, 0.5) == []
    finally:
        _kill(pids)


async def test_agent_exit_stops_its_group_and_ends_stdout() -> None:
    """An agent that exits leaves a grandchild holding stdout: EOF must still come."""
    ch = StdioChannel.spawn(_agent("exit", gc_ignore=True, gc_stdout=True))
    pids = await _pids(ch)
    try:
        # Without the group sweep, the grandchild keeps stdout open for 60 s.
        assert await asyncio.wait_for(ch.recv(), 10) is None
        assert ch.returncode == 0
        assert _alive_after(pids, 0.5) == []
    finally:
        _kill(pids)
        await ch.close()


@posix_only
async def test_kill_on_exit_false_leaves_the_tree_alone() -> None:
    ch = StdioChannel.spawn(_agent("eof"), kill_on_exit=False)
    pids = await _pids(ch)
    try:
        await ch.close()
        assert ch.returncode == 0
        assert _alive_after(pids[1:], 0.0) == pids[1:]  # the grandchild is not ours to stop
    finally:
        _kill(pids)


HARNESS_SIGNALS = textwrap.dedent(
    """
    import asyncio, atexit, json, signal, sys

    got, pids = [], []
    signal.signal(signal.SIGTERM, lambda *a: got.append("SIGTERM"))
    signal.signal(signal.SIGHUP, lambda *a: got.append("SIGHUP"))
    # Registered before stdiorpc's own exit hook, so it runs after it.
    atexit.register(lambda: print(json.dumps({"pids": pids, "got": got}), flush=True))

    from stdiorpc import StdioChannel

    agent = json.loads(sys.argv[1])

    async def main():
        for kill_on_exit in (False, True):
            ch = StdioChannel.spawn(agent, kill_on_exit=kill_on_exit)
            info = json.loads(await ch.recv())
            pids.extend([info["pid"], info["grandchild"]])
            await ch.close(graceful_timeout=0.2, terminate_timeout=0.5)
        ch = StdioChannel.spawn(agent)  # left open: terminated at exit
        info = json.loads(await ch.recv())
        pids.extend([info["pid"], info["grandchild"]])
        return ch

    ch = asyncio.run(main())
    """
)


@posix_only
def test_callers_own_process_group_is_never_signalled() -> None:
    """Runs in a fresh session so a stray `killpg` would hit the harness, not pytest."""
    agent = _agent("hang", ignore=True, gc_ignore=True)
    proc = subprocess.run(
        [sys.executable, "-c", HARNESS_SIGNALS, json.dumps(agent)],
        capture_output=True,
        text=True,
        timeout=25,
        start_new_session=True,
    )
    out = json.loads(proc.stdout.splitlines()[-1]) if proc.stdout else {}
    pids = out.get("pids", [])
    try:
        assert proc.returncode == 0, proc.stderr
        assert out["got"] == []
    finally:
        _kill(pids)


HARNESS_EXIT = textwrap.dedent(
    """
    import asyncio, json, sys
    from stdiorpc import StdioChannel

    agent = json.loads(sys.argv[1])
    channels = []

    async def main():
        ch = StdioChannel.spawn(agent)
        channels.append(ch)
        info = json.loads(await ch.recv())
        print(json.dumps([info["pid"], info["grandchild"]]), flush=True)

    asyncio.run(main())
    # exits without closing the channel (e.g. a TUI quitting without awaiting cleanup)
    """
)


@posix_only
def test_children_left_open_at_exit_are_terminated() -> None:
    """Interpreter exit stops a tree that ignores SIGTERM (PDEATHSIG would only TERM it)."""
    agent = _agent("hang", ignore=True, gc_ignore=True)
    proc = subprocess.run(
        [sys.executable, "-c", HARNESS_EXIT, json.dumps(agent)],
        capture_output=True,
        text=True,
        timeout=25,
        start_new_session=True,
    )
    pids = json.loads(proc.stdout.splitlines()[-1]) if proc.stdout else []
    try:
        assert proc.returncode == 0, proc.stderr
        assert len(pids) == 2
        assert _alive_after(pids, 1.0) == []
    finally:
        _kill(pids)


@posix_only
async def test_agent_exit_is_reported_while_its_tree_is_still_ending() -> None:
    """A leftover that ignores SIGTERM delays neither EOF nor a `close()` with a short timeout."""
    ch = StdioChannel.spawn(_agent("exit", gc_ignore=True))
    pids = await _pids(ch)
    try:
        start = time.monotonic()
        assert await asyncio.wait_for(ch.recv(), 10) is None
        assert time.monotonic() - start < 1.5  # the leftovers get 2 s before SIGKILL
        start = time.monotonic()
        await ch.close(terminate_timeout=0.1)
        assert time.monotonic() - start < 1.0
        assert _alive_after(pids, 0.5) == []  # and close() still leaves nothing behind
    finally:
        _kill(pids)


@posix_only
async def test_dropped_channel_ends_the_tree() -> None:
    ch = StdioChannel.spawn(_agent("hang", ignore=True, gc_ignore=True))
    pids = await _pids(ch)
    try:
        del ch
        gc.collect()
        assert await asyncio.to_thread(_alive_after, pids, 5.0) == []
    finally:
        _kill(pids)


@pytest.mark.skipif(sys.platform != "linux", reason="PR_SET_CHILD_SUBREAPER")
def test_adopted_zombies_do_not_delay_close() -> None:
    """As PID 1 of a container the program adopts the orphans: nobody else reaps them."""
    code = textwrap.dedent(
        """
        import asyncio, ctypes, json, sys, time
        from stdiorpc import StdioChannel

        assert ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) == 0  # PR_SET_CHILD_SUBREAPER

        async def main():
            ch = StdioChannel.spawn(json.loads(sys.argv[1]))
            await ch.recv()
            start = time.monotonic()
            await ch.close(graceful_timeout=5.0, terminate_timeout=4.0)
            print(time.monotonic() - start)

        asyncio.run(main())
        """
    )
    argv = [sys.executable, "-c", code, json.dumps(_agent("eof"))]
    proc = subprocess.run(argv, capture_output=True, text=True, timeout=25)
    assert proc.returncode == 0, proc.stderr
    assert float(proc.stdout) < 2.0


@pytest.mark.skipif(sys.platform != "linux", reason="needs a subreaper")
def test_exited_processes_that_nobody_reaps_are_not_waited_for(tmp_path) -> None:
    """In many containers, PID 1 is a program that doesn't reap orphans."""
    code = textwrap.dedent(
        """
        import asyncio, os, sys
        from stdiorpc import StdioChannel
        from stdiorpc._core import terminate_process_groups

        FINISH = "trap 'sleep 0.3; echo > finished; exit' TERM; while :; do sleep 0.05; done"

        async def main():
            for command in ("sleep 60 & cat", f"({FINISH}) >&2 & sleep 60 & cat"):
                channel = StdioChannel.spawn(["sh", "-c", command], cwd=sys.argv[1])
                await asyncio.sleep(0.3)
                await channel.close(terminate_timeout=60)
            print(os.listdir(sys.argv[1]))
            channel = StdioChannel.spawn(["sh", "-c", "sleep 60 & sleep 60"])
            await asyncio.sleep(0.3)
            terminate_process_groups(60_000)
            print("done", flush=True)
            os._exit(0)

        asyncio.run(main())
        """
    )
    reaper = textwrap.dedent(
        """
        import ctypes, subprocess, sys
        PR_SET_CHILD_SUBREAPER = 36
        assert ctypes.CDLL(None).prctl(PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) == 0
        sys.exit(subprocess.Popen(sys.argv[1:]).wait())
        """
    )
    proc = subprocess.run(
        [sys.executable, "-c", reaper, sys.executable, "-c", code, tmp_path],
        stdout=subprocess.PIPE,
        text=True,
        timeout=20,
    )
    assert proc.stdout.splitlines() == ["['finished']", "done"]


@pytest.mark.parametrize("kill_on_exit", [True, False])
def test_close_in_a_later_exit_hook_ends_the_agent(kill_on_exit: bool) -> None:
    """An exit hook registered before stdiorpc was imported runs after stdiorpc's own."""
    code = textwrap.dedent(
        """
        import asyncio, atexit, json, sys

        loop = asyncio.new_event_loop()

        def cleanup():
            async def close():
                try:
                    await ch.flush(timeout=1.0)
                except Exception:
                    pass  # already terminated
                return await ch.close(graceful_timeout=5.0)

            code = loop.run_until_complete(asyncio.wait_for(close(), 10))
            print(json.dumps([pid, code, loop.run_until_complete(ch.wait(timeout=1.0))]))

        atexit.register(cleanup)
        from stdiorpc import StdioChannel

        async def main():
            ch = StdioChannel.spawn(json.loads(sys.argv[1]), kill_on_exit=sys.argv[2] == "True")
            return ch, json.loads(await ch.recv())

        ch, info = loop.run_until_complete(main())
        pid = info["pid"]
        print(json.dumps(info["grandchild"]), flush=True)
        """
    )
    argv = [sys.executable, "-c", code, json.dumps(_agent("eof")), str(kill_on_exit)]
    proc = subprocess.run(argv, capture_output=True, text=True, timeout=25)
    lines = proc.stdout.splitlines()
    pids = [json.loads(lines[0])] if lines else []
    try:
        assert len(lines) == 2, proc.stderr
        pid, returncode, waited = json.loads(lines[1])
        pids.append(pid)
        assert _alive_after([pid], 0.5) == []
        # Windows and `kill_on_exit=False`: ended by close() (stdin EOF), not by the hook
        assert returncode == waited == (-signal.SIGTERM if POSIX and kill_on_exit else 0)
    finally:
        _kill(pids)


def test_close_in_a_later_exit_hook_after_a_cancelled_close() -> None:
    """The answer to the first call is lost at exit; the second one must not wait for it."""
    code = textwrap.dedent(
        """
        import asyncio, atexit, sys

        loop = asyncio.new_event_loop()
        atexit.register(lambda: print(loop.run_until_complete(ch.close())))
        from stdiorpc import StdioChannel

        async def main():
            ch = StdioChannel.spawn([sys.executable, "-c", "import time; time.sleep(60)"])
            closing = asyncio.create_task(ch.close(graceful_timeout=0.5))
            await asyncio.sleep(0)
            closing.cancel()
            return ch

        ch = loop.run_until_complete(main())
        """
    )
    proc = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=25)
    assert proc.returncode == 0, proc.stderr
    assert int(proc.stdout) != 0


@posix_only
async def test_leftovers_get_sigterm_once(tmp_path) -> None:
    """A second SIGTERM means "abort" to many programs: it must not cut their cleanup short."""
    log = tmp_path / "log"
    grandchild = textwrap.dedent(
        f"""
        import signal, sys, time
        def term(*_):
            with open({str(log)!r}, "a") as f:
                f.write("TERM ")
        signal.signal(signal.SIGTERM, term)
        sys.stderr.write("ready\\n"); sys.stderr.flush()
        end = time.monotonic() + 30
        while time.monotonic() < end:
            time.sleep(0.05)
            if (seen := __import__("os").path.exists({str(log)!r})):
                time.sleep(0.3)
                break
        with open({str(log)!r}, "a") as f:
            f.write("cleaned up")
        """
    )
    agent = textwrap.dedent(
        """
        import subprocess, sys, time
        gc = subprocess.Popen([sys.executable, "-c", sys.argv[1]], stderr=subprocess.PIPE)
        gc.stderr.readline()
        print("{}", flush=True)
        time.sleep(60)
        """
    )
    ch = StdioChannel.spawn([sys.executable, "-c", agent, grandchild])
    assert await asyncio.wait_for(ch.recv(), 15) is not None
    await ch.close(graceful_timeout=0.1, terminate_timeout=5.0)
    assert log.read_text() == "TERM cleaned up"
