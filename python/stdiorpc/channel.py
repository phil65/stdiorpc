"""Layer 1: Universal framed stdio channel backed by Rust `stdiorpc._core`."""

from __future__ import annotations

import asyncio
import atexit
import contextlib
import contextvars
import logging
import os
import weakref
from collections import deque
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from dataclasses import dataclass
from enum import IntEnum
from pathlib import Path
from typing import Any, Self

from stdiorpc._core import (
    EV_EOF,
    EV_SKIPPED,
    EV_STDERR,
    FRAMING_CONTENT_LENGTH,
    FRAMING_NDJSON,
    NativeChannel,
    terminate_process_groups,
)
from stdiorpc.exceptions import ChannelClosedError, FlushTimeoutError

logger = logging.getLogger(__name__)

# How long children get after SIGTERM at interpreter exit before they are SIGKILLed.
EXIT_GRACE = 2.0

# How many stderr lines and skipped messages are reported before other tasks get their turn.
CONTROL_BATCH = 128


def _terminate_children_at_exit() -> None:
    # Channels still open at exit (the program quit without awaiting `close()`): stop their
    # process groups. Without this a child that ignores stdin EOF and SIGTERM, or anything
    # it started, outlives the program (on Linux the direct child only gets PDEATHSIG's
    # SIGTERM; on macOS nothing). Waits only while a group is still running.
    terminate_process_groups(int(EXIT_GRACE * 1000))


atexit.register(_terminate_children_at_exit)


class Framing(IntEnum):
    """Wire framing protocol for a `StdioChannel` or `JsonRpcChannel`."""

    NDJSON = FRAMING_NDJSON
    CONTENT_LENGTH = FRAMING_CONTENT_LENGTH


@dataclass(frozen=True, slots=True)
class ChannelStats:
    """Cumulative wire counters maintained atomically in Rust."""

    frames_in: int
    frames_out: int
    bytes_in: int
    bytes_out: int
    skipped_frames: int
    write_batches: int


def _to_bytes(payload: bytes | bytearray | memoryview | str) -> bytes:
    if isinstance(payload, bytes):
        return payload
    if isinstance(payload, str):
        return payload.encode()
    return bytes(payload)


def _normalize_command(command: str | Sequence[str]) -> tuple[str, list[str]]:
    if isinstance(command, str):
        return command, []
    items = list(command)
    if not items:
        raise ValueError("command must not be empty")
    return items[0], items[1:]


def _split_env(
    env: Mapping[str, str | None] | None,
) -> tuple[dict[str, str] | None, list[str] | None]:
    if env is None:
        return None, None
    set_vars: dict[str, str] = {}
    remove_vars: list[str] = []
    for k, v in env.items():
        if v is None:
            remove_vars.append(k)
        else:
            set_vars[k] = v
    return (set_vars or None), (remove_vars or None)


def _weak_waker(
    on_readable: Callable[[], None], loop: asyncio.AbstractEventLoop
) -> Callable[[], None]:
    """Build the wake callback Rust calls from its I/O thread, without keeping the channel alive.

    Rust holds the callback as long as the native channel lives. A bound method would form a
    channel -> native channel -> callback -> channel cycle the garbage collector can't see
    through the extension: a channel dropped without `close()` would never be collected and
    its child process never terminated.
    """
    ref = weakref.WeakMethod(on_readable)

    def wake() -> None:
        callback = ref()
        if callback is not None:
            with contextlib.suppress(RuntimeError):  # loop closed
                loop.call_soon_threadsafe(callback)

    return wake


def _require_unix(name: str) -> None:
    if os.name == "nt":
        raise NotImplementedError(f"{name}() isn't supported on Windows, only spawn()")


def _resolve_user(user: str | int | None) -> tuple[int | None, int | None]:
    if user is None:
        return None, None
    if isinstance(user, int):
        return user, None
    import pwd

    entry = pwd.getpwnam(user)
    return entry.pw_uid, entry.pw_gid


async def _native_closed(native: NativeChannel, timeouts_ms: tuple[int, int, int]) -> int | None:
    """Close a channel, or join the running close, from a loop that isn't the channel's."""
    loop = asyncio.get_running_loop()
    closed: asyncio.Future[int | None] = loop.create_future()

    def _on_done(code: int | None) -> None:
        def _resolve() -> None:
            if not closed.done():
                closed.set_result(code)

        with contextlib.suppress(RuntimeError):
            loop.call_soon_threadsafe(_resolve)

    native.close_async(*timeouts_ms, _on_done)
    return await closed


class StdioChannel:
    """High-throughput framed stdio transport (NDJSON or LSP Content-Length).

    Speaks raw UTF-8 JSON `bytes` at the boundary so callers can feed frames directly into
    `Model.model_validate_json(frame)` / `model.model_dump_json().encode()` in a single native pass.
    """

    def __init__(
        self,
        native: NativeChannel,
        *,
        loop: asyncio.AbstractEventLoop,
        on_stderr: Callable[[str], Any] | None = None,
        on_skipped: Callable[[str, bytes], Any] | None = None,
    ) -> None:
        self._native = native
        self._loop = loop
        # Callbacks see the context variables of the code that opened the channel, as those of
        # asyncio's transports do. Each gets a copy: what it sets is not for the next one.
        self._context = contextvars.copy_context()
        self._on_stderr = on_stderr
        self._on_skipped = on_skipped
        self._buffer: deque[bytes] = deque()
        self._eof = False
        self._closed = False
        self._eof_returncode: int | None = None
        self._drain_scheduled = False
        self._data_ready = asyncio.Event()
        self._closed_event = asyncio.Event()
        self._close_done: asyncio.Future[int | None] = loop.create_future()
        self._native.set_waker(_weak_waker(self._on_readable, loop))
        self._on_readable()

    @classmethod
    def spawn(
        cls,
        command: str | Sequence[str],
        *,
        cwd: str | Path | None = None,
        env: Mapping[str, str | None] | None = None,
        clear_env: bool = False,
        user: str | int | None = None,
        framing: Framing = Framing.NDJSON,
        max_frame_bytes: int = 16 * 1024 * 1024,
        skip_non_json: bool = True,
        stderr_tail_lines: int = 200,
        on_stderr: Callable[[str], Any] | None = None,
        on_skipped: Callable[[str, bytes], Any] | None = None,
        max_incoming_frames: int = 4096,
        max_incoming_bytes: int = 64 * 1024 * 1024,
        record_path: str | Path | None = None,
        kill_on_exit: bool = True,
        reject_windows_batch: bool = True,
    ) -> StdioChannel:
        """Spawn a child process with Rust-managed pipes, framing, stderr drain, and orphan kill."""
        loop = asyncio.get_running_loop()
        program, args = _normalize_command(command)
        env_set, env_remove = _split_env(env)
        uid, gid = _resolve_user(user)
        native = NativeChannel.spawn(
            program,
            args,
            cwd=os.fspath(cwd) if cwd is not None else None,
            env=env_set,
            env_remove=env_remove,
            clear_env=clear_env,
            uid=uid,
            gid=gid,
            framing=int(framing),
            max_frame_bytes=max_frame_bytes,
            skip_non_json=skip_non_json,
            rpc_mode=False,
            stderr_tail_lines=stderr_tail_lines,
            emit_stderr_events=on_stderr is not None,
            max_incoming_frames=max_incoming_frames,
            max_incoming_bytes=max_incoming_bytes,
            record_path=os.fspath(record_path) if record_path is not None else None,
            kill_on_exit=kill_on_exit,
            reject_windows_batch=reject_windows_batch,
        )
        return cls(native, loop=loop, on_stderr=on_stderr, on_skipped=on_skipped)

    @classmethod
    def stdio(
        cls,
        *,
        framing: Framing = Framing.NDJSON,
        max_frame_bytes: int = 16 * 1024 * 1024,
        skip_non_json: bool = True,
        on_skipped: Callable[[str, bytes], Any] | None = None,
        max_incoming_frames: int = 4096,
        max_incoming_bytes: int = 64 * 1024 * 1024,
        record_path: str | Path | None = None,
    ) -> StdioChannel:
        """Attach to this process's own stdin/stdout (server mode)."""
        _require_unix(f"{cls.__name__}.stdio")
        loop = asyncio.get_running_loop()
        native = NativeChannel.from_own_stdio(
            framing=int(framing),
            max_frame_bytes=max_frame_bytes,
            skip_non_json=skip_non_json,
            rpc_mode=False,
            max_incoming_frames=max_incoming_frames,
            max_incoming_bytes=max_incoming_bytes,
            record_path=os.fspath(record_path) if record_path is not None else None,
        )
        return cls(native, loop=loop, on_skipped=on_skipped)

    @classmethod
    def from_fds(
        cls,
        read_fd: int,
        write_fd: int,
        *,
        framing: Framing = Framing.NDJSON,
        max_frame_bytes: int = 16 * 1024 * 1024,
        skip_non_json: bool = True,
        on_skipped: Callable[[str, bytes], Any] | None = None,
        max_incoming_frames: int = 4096,
        max_incoming_bytes: int = 64 * 1024 * 1024,
        record_path: str | Path | None = None,
    ) -> StdioChannel:
        """Attach to existing Unix file descriptors (duplicates them; ideal for pipe tests)."""
        _require_unix(f"{cls.__name__}.from_fds")
        loop = asyncio.get_running_loop()
        native = NativeChannel.from_raw_fds(
            read_fd,
            write_fd,
            framing=int(framing),
            max_frame_bytes=max_frame_bytes,
            skip_non_json=skip_non_json,
            rpc_mode=False,
            max_incoming_frames=max_incoming_frames,
            max_incoming_bytes=max_incoming_bytes,
            record_path=os.fspath(record_path) if record_path is not None else None,
        )
        return cls(native, loop=loop, on_skipped=on_skipped)

    def _on_readable(self) -> None:
        # Always drain control events (`stderr`, `skipped`) promptly without pulling data
        # frames out of Rust's bounded `IncomingQueue` (preserving OS pipe backpressure).
        self._drain_scheduled = False
        self._drain_some_control()
        self._data_ready.set()
        # Also without a reader that takes the EOF out of the queue. `closed` is already set
        # while `close()` is running, which sets the event itself when it is done.
        if self._native.closed and not self._closed:
            self._closed_event.set()

    def _drain_some_control(self) -> None:
        """Call the callbacks for some events; the others follow when other tasks had a turn."""
        if self._drain_control(CONTROL_BATCH) and not self._drain_scheduled:
            self._drain_scheduled = True
            self._loop.call_soon(self._on_readable)

    def _drain_control(self, max_items: int | None = None) -> bool:
        """Call the callbacks for all events in the queue. Returns whether `max_items` left any."""
        items, has_more = self._native.drain_control(max_items)
        for item in items:
            tag = item[0]
            if tag == EV_STDERR and self._on_stderr is not None:
                try:
                    self._context.copy().run(self._on_stderr, item[1])
                except Exception:
                    logger.exception("StdioChannel on_stderr callback failed")
            elif tag == EV_SKIPPED and self._on_skipped is not None:
                try:
                    self._context.copy().run(self._on_skipped, item[1], item[2])
                except Exception:
                    logger.exception("StdioChannel on_skipped callback failed")
        return has_more

    def _pull_native_frames(self, max_items: int) -> list[bytes]:
        self._drain_some_control()
        items, has_more = self._native.drain_batch(max_items)
        out: list[bytes] = []
        for item in items:
            if isinstance(item, bytes):
                out.append(item)
            elif item[0] == EV_EOF:
                self._drain_control()
                self._eof = True
                self._eof_returncode = item[1]
                self._closed_event.set()
        if has_more and not self._eof:
            self._data_ready.set()
        return out

    @property
    def pid(self) -> int | None:
        return self._native.pid

    @property
    def returncode(self) -> int | None:
        code = self._native.returncode
        return code if code is not None else self._eof_returncode

    @property
    def closed(self) -> bool:
        return self._closed or self._eof or self._native.closed

    @property
    def is_writable(self) -> bool:
        return self._native.is_writable

    @property
    def stdin_closed(self) -> bool:
        return self._native.stdin_closed

    @property
    def stderr_tail(self) -> list[str]:
        return self._native.stderr_tail()

    @property
    def stats(self) -> ChannelStats:
        return ChannelStats(*self._native.stats())

    def end_input(self) -> None:
        """Half-close stdin (flush queued writes & send EOF) while continuing to read stdout."""
        self._native.close_stdin()

    def send_nowait(self, payload: bytes | bytearray | memoryview | str) -> None:
        """Frame and enqueue `payload` without awaiting (coalesced on the Rust I/O thread)."""
        try:
            self._native.send_nowait(_to_bytes(payload))
        except ConnectionError as exc:
            raise ChannelClosedError(str(exc)) from exc

    async def send(
        self,
        payload: bytes | bytearray | memoryview | str,
        *,
        flush: bool = False,
        timeout: float = 5.0,
    ) -> None:
        """Enqueue a framed payload and optionally await OS pipe flush."""
        self.send_nowait(payload)
        if flush:
            await self.flush(timeout=timeout)

    async def flush(self, timeout: float = 5.0) -> None:
        """Wait until all previously queued frames have been written to the OS pipe.

        Raises `FlushTimeoutError` if the peer doesn't read them in time. They stay queued, so
        don't send them again.
        """
        fut: asyncio.Future[None] = self._loop.create_future()

        def _on_done(err: str | None, timed_out: bool) -> None:
            def _resolve() -> None:
                if fut.done():
                    return
                if err is None:
                    fut.set_result(None)
                elif timed_out:
                    fut.set_exception(FlushTimeoutError(err))
                else:
                    fut.set_exception(ChannelClosedError(err))

            with contextlib.suppress(RuntimeError):
                self._loop.call_soon_threadsafe(_resolve)

        try:
            self._native.flush_async(max(1, int(timeout * 1000)), _on_done)
        except ConnectionError as exc:
            raise ChannelClosedError(str(exc)) from exc
        await fut

    async def recv_batch(self, max_items: int = 64) -> list[bytes]:
        """Receive up to `max_items` raw frames in one call, returning `[]` on EOF."""
        while True:
            if self._buffer:
                take = min(len(self._buffer), max_items)
                if take == len(self._buffer):
                    out = list(self._buffer)
                    self._buffer.clear()
                else:
                    out = [self._buffer.popleft() for _ in range(take)]
                return out
            pulled = self._pull_native_frames(max_items)
            if pulled:
                return pulled
            if self._eof:
                return []
            self._data_ready.clear()
            pulled = self._pull_native_frames(max_items)
            if pulled:
                return pulled
            if self._eof:
                return []
            await self._data_ready.wait()

    async def recv(self) -> bytes | None:
        """Receive the next raw frame, or `None` on EOF."""
        if self._buffer:
            return self._buffer.popleft()
        batch = await self.recv_batch(64)
        if not batch:
            return None
        if len(batch) > 1:
            self._buffer.extend(batch[1:])
        return batch[0]

    async def __aiter__(self) -> AsyncIterator[bytes]:
        # `recv()` keeps the rest of its batch in the buffer: a batch held here would be lost
        # when the consumer leaves the loop.
        while (frame := await self.recv()) is not None:
            yield frame
            while self._buffer:
                yield self._buffer.popleft()

    async def wait(self, timeout: float | None = None) -> int | None:
        """Wait for the managed child process to exit (without sending SIGTERM)."""
        fut: asyncio.Future[int | None] = self._loop.create_future()

        def _on_done(code: int | None, err: str | None) -> None:
            def _resolve() -> None:
                self._drain_control()
                if code is not None:
                    self._eof_returncode = code
                if fut.done():
                    return
                if err is not None:
                    fut.set_exception(TimeoutError(err))
                else:
                    fut.set_result(code)

            with contextlib.suppress(RuntimeError):
                self._loop.call_soon_threadsafe(_resolve)

        timeout_ms = max(1, int(timeout * 1000)) if timeout is not None else None
        self._native.wait_async(timeout_ms, _on_done)
        return await fut

    async def wait_closed(self) -> int | None:
        """Wait until the peer sends EOF or `close()` completes.

        This needs no reader, unless the peer writes more than the channel buffers
        (`max_incoming_frames`, `max_incoming_bytes`).
        """
        await self._closed_event.wait()
        self._drain_control()
        return self.returncode

    async def close(
        self,
        *,
        flush_timeout: float = 2.0,
        graceful_timeout: float = 1.0,
        terminate_timeout: float = 2.0,
    ) -> int | None:
        """Flush queued frames, close stdin, and cleanly terminate the child process.

        Every call returns the exit code once the channel is closed; the timeouts of the first
        one apply. Cancelling a call doesn't stop the closing. Works from any event loop, also
        when the channel's own loop is closed.
        """
        done = self._close_done
        if done.done():
            return done.result()
        self._closed = True

        def _on_done(code: int | None) -> None:
            def _resolve() -> None:
                self._drain_control()
                self._eof = True
                if code is not None:
                    self._eof_returncode = code
                self._data_ready.set()
                self._closed_event.set()
                if not done.done():
                    done.set_result(code)

            with contextlib.suppress(RuntimeError):
                self._loop.call_soon_threadsafe(_resolve)

        timeouts_ms = (
            max(1, int(flush_timeout * 1000)),
            max(1, int(graceful_timeout * 1000)),
            max(1, int(terminate_timeout * 1000)),
        )
        # While the channel is closing, a further call here joins the running close.
        self._native.close_async(*timeouts_ms, _on_done)
        if asyncio.get_running_loop() is not self._loop:
            return await _native_closed(self._native, timeouts_ms)
        return await asyncio.shield(done)

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *args: object) -> None:
        await self.close()
