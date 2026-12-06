"""Layer 2: Zero-copy JSON-RPC 2.0 channel backed by Rust `stdiorpc._core`."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import os
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextvars import ContextVar
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal, Self

from stdiorpc._core import (
    EV_EOF,
    EV_SKIPPED,
    EV_STDERR,
    RPC_BATCH,
    RPC_INVALID,
    RPC_INVALID_ID_REQUEST,
    RPC_INVALID_METHOD,
    RPC_NOTIFICATION,
    RPC_REQUEST,
    RPC_RESPONSE_ERR,
    RPC_RESPONSE_OK,
    NativeChannel,
)
from stdiorpc.channel import ChannelStats, Framing, _normalize_command, _to_bytes
from stdiorpc.exceptions import ChannelClosedError, ProcessExitError, RpcError

RpcId = int | str

# Tracks the completion future of the notification currently being handled by this task so
# notification-before-response barriers never deadlock when a handler issues a request.
_current_notification: ContextVar[asyncio.Future[None] | None] = ContextVar(
    "stdiorpc_current_notification", default=None
)
current_request_id: ContextVar[RpcId | None] = ContextVar(
    "stdiorpc_current_request_id", default=None
)


@dataclass(frozen=True, slots=True)
class RpcRequest:
    """Incoming JSON-RPC 2.0 request with raw UTF-8 `params` bytes."""

    id: RpcId | None
    method: str
    params: bytes | None


@dataclass(frozen=True, slots=True)
class RpcNotification:
    """Incoming JSON-RPC 2.0 notification with raw UTF-8 `params` bytes."""

    method: str
    params: bytes | None


IncomingRpcMessage = RpcRequest | RpcNotification
RpcHandler = Callable[[IncomingRpcMessage], Awaitable[bytes | str | None] | bytes | str | None]


def _is_valid_id(value: Any) -> bool:
    return isinstance(value, str) or (isinstance(value, int) and not isinstance(value, bool))


class JsonRpcChannel:
    """High-performance bidirectional JSON-RPC 2.0 channel over framed stdio.

    Rust parses only the JSON-RPC envelope (`id`, `method`, `result`/`error`) via zero-copy
    `RawValue` slicing; `params`, `result`, and `error` stay raw `bytes` so Pydantic
    `Model.model_validate_json(...)` parses directly from wire bytes in one native pass.

    Supports both:
    - **Callback mode** (`handler=...`): dispatches requests/notifications automatically with
      `$/cancel_request` support and `aclientp`'s notification-before-response ordering barrier.
    - **Pull mode** (`async for msg in rpc.incoming():`): yields `RpcRequest | RpcNotification`
      while still correlating outgoing `await rpc.request(...)` calls automatically.
    """

    def __init__(
        self,
        native: NativeChannel,
        *,
        loop: asyncio.AbstractEventLoop,
        handler: RpcHandler | None = None,
        cancel_method: str | None = "$/cancel_request",
        strict_request_ids: bool = False,
        reject_batches: bool = False,
        on_stderr: Callable[[str], Any] | None = None,
        on_skipped: Callable[[str, bytes], Any] | None = None,
    ) -> None:
        self._native = native
        self._loop = loop
        self._handler = handler
        self._cancel_method = cancel_method
        self._strict_request_ids = strict_request_ids
        self._reject_batches = reject_batches
        self._on_stderr = on_stderr
        self._on_skipped = on_skipped

        self._next_id = 1
        self._pending_requests: dict[int, asyncio.Future[bytes]] = {}
        self._handled_before: dict[int, set[asyncio.Future[None]]] = {}
        self._pending_notifications: set[asyncio.Future[None]] = set()
        self._inflight_handlers: dict[RpcId, asyncio.Task[None] | Literal["cancelled"]] = {}
        self._background_tasks: set[asyncio.Task[Any]] = set()

        self._incoming_queue: deque[IncomingRpcMessage] = deque()
        self._incoming_ready = asyncio.Event()
        self._closed_event = asyncio.Event()
        self._eof = False
        self._closed = False
        self._eof_returncode: int | None = None
        self._drain_scheduled = False

        self._native.set_waker(self._wake_from_rust)
        self._on_readable()

    @classmethod
    def spawn(
        cls,
        command: str | Sequence[str],
        *,
        handler: RpcHandler | None = None,
        cwd: str | Path | None = None,
        env: Mapping[str, str] | None = None,
        clear_env: bool = False,
        framing: Framing = Framing.NDJSON,
        max_frame_bytes: int = 16 * 1024 * 1024,
        skip_non_json: bool = True,
        stderr_tail_lines: int = 200,
        cancel_method: str | None = "$/cancel_request",
        strict_request_ids: bool = False,
        reject_batches: bool = False,
        on_stderr: Callable[[str], Any] | None = None,
        on_skipped: Callable[[str, bytes], Any] | None = None,
        max_incoming_frames: int = 4096,
        max_incoming_bytes: int = 64 * 1024 * 1024,
        record_path: str | Path | None = None,
        kill_on_exit: bool = True,
        reject_windows_batch: bool = True,
    ) -> JsonRpcChannel:
        loop = asyncio.get_running_loop()
        program, args = _normalize_command(command)
        native = NativeChannel.spawn(
            program,
            args,
            cwd=os.fspath(cwd) if cwd is not None else None,
            env=dict(env) if env is not None else None,
            clear_env=clear_env,
            framing=int(framing),
            max_frame_bytes=max_frame_bytes,
            skip_non_json=skip_non_json,
            rpc_mode=True,
            stderr_tail_lines=stderr_tail_lines,
            emit_stderr_events=on_stderr is not None,
            max_incoming_frames=max_incoming_frames,
            max_incoming_bytes=max_incoming_bytes,
            record_path=os.fspath(record_path) if record_path is not None else None,
            kill_on_exit=kill_on_exit,
            reject_windows_batch=reject_windows_batch,
        )
        return cls(
            native,
            loop=loop,
            handler=handler,
            cancel_method=cancel_method,
            strict_request_ids=strict_request_ids,
            reject_batches=reject_batches,
            on_stderr=on_stderr,
            on_skipped=on_skipped,
        )

    @classmethod
    def stdio(
        cls,
        *,
        handler: RpcHandler | None = None,
        framing: Framing = Framing.NDJSON,
        max_frame_bytes: int = 16 * 1024 * 1024,
        skip_non_json: bool = True,
        cancel_method: str | None = "$/cancel_request",
        strict_request_ids: bool = False,
        reject_batches: bool = False,
        on_skipped: Callable[[str, bytes], Any] | None = None,
        max_incoming_frames: int = 4096,
        max_incoming_bytes: int = 64 * 1024 * 1024,
        record_path: str | Path | None = None,
    ) -> JsonRpcChannel:
        loop = asyncio.get_running_loop()
        native = NativeChannel.from_own_stdio(
            framing=int(framing),
            max_frame_bytes=max_frame_bytes,
            skip_non_json=skip_non_json,
            rpc_mode=True,
            max_incoming_frames=max_incoming_frames,
            max_incoming_bytes=max_incoming_bytes,
            record_path=os.fspath(record_path) if record_path is not None else None,
        )
        return cls(
            native,
            loop=loop,
            handler=handler,
            cancel_method=cancel_method,
            strict_request_ids=strict_request_ids,
            reject_batches=reject_batches,
            on_skipped=on_skipped,
        )

    @classmethod
    def from_fds(
        cls,
        read_fd: int,
        write_fd: int,
        *,
        handler: RpcHandler | None = None,
        framing: Framing = Framing.NDJSON,
        max_frame_bytes: int = 16 * 1024 * 1024,
        skip_non_json: bool = True,
        cancel_method: str | None = "$/cancel_request",
        strict_request_ids: bool = False,
        reject_batches: bool = False,
        on_skipped: Callable[[str, bytes], Any] | None = None,
        max_incoming_frames: int = 4096,
        max_incoming_bytes: int = 64 * 1024 * 1024,
        record_path: str | Path | None = None,
    ) -> JsonRpcChannel:
        loop = asyncio.get_running_loop()
        native = NativeChannel.from_raw_fds(
            read_fd,
            write_fd,
            framing=int(framing),
            max_frame_bytes=max_frame_bytes,
            skip_non_json=skip_non_json,
            rpc_mode=True,
            max_incoming_frames=max_incoming_frames,
            max_incoming_bytes=max_incoming_bytes,
            record_path=os.fspath(record_path) if record_path is not None else None,
        )
        return cls(
            native,
            loop=loop,
            handler=handler,
            cancel_method=cancel_method,
            strict_request_ids=strict_request_ids,
            reject_batches=reject_batches,
            on_skipped=on_skipped,
        )

    def _wake_from_rust(self) -> None:
        with contextlib.suppress(RuntimeError):
            self._loop.call_soon_threadsafe(self._on_readable)

    def _on_readable(self) -> None:
        self._drain_scheduled = False
        items, has_more = self._native.drain_batch(128)
        for item in items:
            self._dispatch_native_event(item)
        if has_more and not self._closed and not self._drain_scheduled:
            self._drain_scheduled = True
            self._loop.call_soon(self._on_readable)

    def _dispatch_native_event(self, item: tuple[Any, ...]) -> None:
        tag = item[0]
        if tag == RPC_NOTIFICATION:
            method: str = item[2]
            params: bytes | None = item[3]
            if self._cancel_method and method == self._cancel_method:
                self._handle_cancel_notification(params)
                return
            msg = RpcNotification(method=method, params=params)
            if self._handler is not None:
                self._spawn_notification_handler(msg)
            else:
                self._incoming_queue.append(msg)
                self._incoming_ready.set()
            return

        if tag == RPC_RESPONSE_OK:
            req_id = item[1]
            result_bytes: bytes = item[3]
            self._resolve_response(req_id, result_bytes, None)
            return

        if tag == RPC_RESPONSE_ERR:
            req_id = item[1]
            error_bytes: bytes = item[3]
            self._resolve_response(req_id, None, RpcError.from_raw_json(error_bytes))
            return

        if tag == RPC_REQUEST:
            req_id = item[1]
            method = item[2]
            params = item[3]
            if self._strict_request_ids and not _is_valid_id(req_id):
                self._safe_send_error(None, -32600, "Invalid Request: id must be int or str")
                return
            req = RpcRequest(id=req_id, method=method, params=params)
            if self._handler is not None:
                self._spawn_request_handler(req)
            else:
                self._incoming_queue.append(req)
                self._incoming_ready.set()
            return

        if tag == RPC_INVALID_ID_REQUEST:
            if self._strict_request_ids:
                self._safe_send_error(None, -32600, "Invalid Request: id must be int or str")
            return

        if tag == RPC_INVALID_METHOD:
            req_id = item[1]
            self._safe_send_error(
                req_id if _is_valid_id(req_id) else None,
                -32600,
                "Invalid Request: method must be a string",
            )
            return

        if tag == RPC_BATCH:
            if self._reject_batches:
                self._safe_send_error(None, -32600, "Invalid Request: JSON-RPC batches unsupported")
            return

        if tag == EV_EOF:
            self._eof = True
            self._eof_returncode = item[1]
            self._fail_pending_requests()
            self._incoming_ready.set()
            self._closed_event.set()
            return

        if tag == EV_STDERR:
            if self._on_stderr is not None:
                self._on_stderr(item[1])
            return

        if tag == EV_SKIPPED:
            if self._on_skipped is not None:
                self._on_skipped(item[1], item[2])
            return

        if tag == RPC_INVALID and self._on_skipped is not None:
            self._on_skipped("invalid_rpc", item[3])

    def _resolve_response(
        self, req_id: Any, result: bytes | None, err: RpcError | None
    ) -> None:
        if not isinstance(req_id, int) or isinstance(req_id, bool):
            return
        fut = self._pending_requests.pop(req_id, None)
        if fut is None or fut.done():
            return
        if self._pending_notifications:
            self._handled_before[req_id] = set(self._pending_notifications)
        if err is not None:
            fut.set_exception(err)
        else:
            fut.set_result(result if result is not None else b"null")

    def _fail_pending_requests(self) -> None:
        if not self._pending_requests:
            return
        code = self.returncode
        tail = self.stderr_tail
        if code is not None and code != 0:
            exc: ChannelClosedError = ProcessExitError(
                "Peer exited while request was in flight",
                returncode=code,
                stderr_tail=tail,
            )
        else:
            exc = ChannelClosedError("Connection closed: peer sent EOF")
        for fut in list(self._pending_requests.values()):
            if not fut.done():
                fut.set_exception(exc)
        self._pending_requests.clear()

    def _handle_cancel_notification(self, params: bytes | None) -> None:
        if not params:
            return
        try:
            parsed = json.loads(params)
        except Exception:
            return
        if not isinstance(parsed, dict):
            return
        target_id = parsed.get("requestId")
        if not _is_valid_id(target_id):
            return
        entry = self._inflight_handlers.get(target_id)
        if isinstance(entry, asyncio.Task):
            entry.cancel()
        elif entry is None:
            # Handle race where cancel arrives before task starts
            self._inflight_handlers[target_id] = "cancelled"

    def _track_task(self, task: asyncio.Task[Any]) -> None:
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)

    def _spawn_notification_handler(self, notif: RpcNotification) -> None:
        handler = self._handler
        assert handler is not None
        try:
            res = handler(notif)
        except Exception:
            return
        if not inspect.isawaitable(res):
            return

        done: asyncio.Future[None] = self._loop.create_future()
        self._pending_notifications.add(done)

        async def _runner() -> None:
            token = _current_notification.set(done)
            try:
                await res
            except asyncio.CancelledError:
                pass
            except Exception:
                pass
            finally:
                _current_notification.reset(token)
                self._pending_notifications.discard(done)
                if not done.done():
                    done.set_result(None)

        self._track_task(self._loop.create_task(_runner(), name=f"stdiorpc.notif.{notif.method}"))

    def _spawn_request_handler(self, req: RpcRequest) -> None:
        handler = self._handler
        assert handler is not None
        req_id = req.id

        if req_id is not None and self._inflight_handlers.pop(req_id, None) == "cancelled":
            self._safe_send_error(req_id, -32800, "Request cancelled")
            return

        token = current_request_id.set(req_id)
        try:
            res = handler(req)
        except RpcError as exc:
            current_request_id.reset(token)
            self._safe_send_error(req_id, exc.code, exc.message, exc.data)
            return
        except Exception as exc:
            current_request_id.reset(token)
            self._safe_send_error(req_id, -32603, f"Internal error: {exc}")
            return
        current_request_id.reset(token)

        if not inspect.isawaitable(res):
            result_bytes = b"null" if res is None else _to_bytes(res)
            with contextlib.suppress(ChannelClosedError):
                self.respond(req_id, result_bytes)
            return

        async def _runner() -> None:
            inner_token = current_request_id.set(req_id)
            try:
                awaited = await res
            except asyncio.CancelledError:
                self._safe_send_error(req_id, -32800, "Request cancelled")
            except RpcError as exc:
                self._safe_send_error(req_id, exc.code, exc.message, exc.data)
            except Exception as exc:
                self._safe_send_error(req_id, -32603, f"Internal error: {exc}")
            else:
                result_bytes = b"null" if awaited is None else _to_bytes(awaited)
                with contextlib.suppress(ChannelClosedError):
                    self.respond(req_id, result_bytes)
            finally:
                current_request_id.reset(inner_token)
                if req_id is not None and self._inflight_handlers.get(req_id) is task:
                    del self._inflight_handlers[req_id]

        task = self._loop.create_task(_runner(), name=f"stdiorpc.req.{req.method}")
        if req_id is not None:
            self._inflight_handlers[req_id] = task
        self._track_task(task)

    def _safe_send_error(
        self,
        request_id: RpcId | None,
        code: int,
        message: str,
        data: bytes | None = None,
    ) -> None:
        with contextlib.suppress(ChannelClosedError):
            self.respond_error(request_id, code, message, data)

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
    def stderr_tail(self) -> list[str]:
        return self._native.stderr_tail()

    @property
    def stats(self) -> ChannelStats:
        return ChannelStats(*self._native.stats())

    async def request(
        self,
        method: str,
        params: bytes | bytearray | memoryview | str | None = None,
    ) -> bytes:
        """Send a JSON-RPC request and return raw UTF-8 `result` bytes.

        Preserves notification-before-response ordering and sends `$/cancel_request`
        synchronously if the awaiting task is cancelled.
        """
        if self.closed:
            raise ChannelClosedError("Connection is closed")
        req_id = self._next_id
        self._next_id += 1
        fut: asyncio.Future[bytes] = self._loop.create_future()
        self._pending_requests[req_id] = fut
        params_bytes = _to_bytes(params) if params is not None else None
        try:
            self._native.send_rpc_request(req_id, method, params_bytes)
        except ConnectionError as exc:
            self._pending_requests.pop(req_id, None)
            raise ChannelClosedError(str(exc)) from exc

        try:
            result = await fut
        except asyncio.CancelledError:
            self._pending_requests.pop(req_id, None)
            if self._cancel_method and not self.closed:
                cancel_params = f'{{"requestId":{req_id}}}'.encode()
                with contextlib.suppress(ConnectionError):
                    self._native.send_rpc_notification(self._cancel_method, cancel_params)
            raise
        finally:
            if (before := self._handled_before.pop(req_id, None)) is not None:
                await self._wait_notifications(before)
        return result

    async def _wait_notifications(self, pending: set[asyncio.Future[None]]) -> None:
        current = _current_notification.get()
        to_wait = {f for f in pending if f is not current and not f.done()}
        if to_wait:
            await asyncio.wait(to_wait)

    async def wait_for_notifications(self) -> None:
        """Wait until all currently in-flight notification handlers finish."""
        if self._pending_notifications:
            await self._wait_notifications(set(self._pending_notifications))

    def notify(
        self,
        method: str,
        params: bytes | bytearray | memoryview | str | None = None,
    ) -> None:
        """Send a JSON-RPC notification without awaiting (coalesced on the Rust writer)."""
        params_bytes = _to_bytes(params) if params is not None else None
        try:
            self._native.send_rpc_notification(method, params_bytes)
        except ConnectionError as exc:
            raise ChannelClosedError(str(exc)) from exc

    def respond(
        self,
        request_id: RpcId | None,
        result: bytes | bytearray | memoryview | str = b"null",
    ) -> None:
        """Send a JSON-RPC success response wrapping raw `result` JSON bytes."""
        try:
            self._native.send_rpc_response(request_id, _to_bytes(result))
        except ConnectionError as exc:
            raise ChannelClosedError(str(exc)) from exc

    def respond_error(
        self,
        request_id: RpcId | None,
        code: int,
        message: str,
        data: bytes | bytearray | memoryview | str | None = None,
    ) -> None:
        """Send a JSON-RPC error response with optional raw `data` JSON bytes."""
        data_bytes = _to_bytes(data) if data is not None else None
        try:
            self._native.send_rpc_error(request_id, code, message, data_bytes)
        except ConnectionError as exc:
            raise ChannelClosedError(str(exc)) from exc

    async def flush(self, timeout: float = 5.0) -> None:
        """Wait until all queued outgoing RPC frames have been written to the OS pipe."""
        fut: asyncio.Future[None] = self._loop.create_future()

        def _on_done(err: str | None) -> None:
            def _resolve() -> None:
                if fut.done():
                    return
                if err is None:
                    fut.set_result(None)
                else:
                    fut.set_exception(ChannelClosedError(err))

            with contextlib.suppress(RuntimeError):
                self._loop.call_soon_threadsafe(_resolve)

        try:
            self._native.flush_async(max(1, int(timeout * 1000)), _on_done)
        except ConnectionError as exc:
            raise ChannelClosedError(str(exc)) from exc
        await fut

    async def incoming_batch(self, max_items: int = 64) -> list[IncomingRpcMessage]:
        """Pull up to `max_items` incoming requests/notifications (pull mode)."""
        while True:
            if self._incoming_queue:
                take = min(len(self._incoming_queue), max_items)
                if take == len(self._incoming_queue):
                    out = list(self._incoming_queue)
                    self._incoming_queue.clear()
                else:
                    out = [self._incoming_queue.popleft() for _ in range(take)]
                if not self._incoming_queue and not self._eof:
                    self._incoming_ready.clear()
                return out
            if self._eof:
                return []
            self._incoming_ready.clear()
            if self._incoming_queue:
                continue
            await self._incoming_ready.wait()

    async def incoming(self) -> AsyncIterator[IncomingRpcMessage]:
        """Iterate incoming requests and notifications in pull mode until EOF."""
        while batch := await self.incoming_batch(64):
            for msg in batch:
                yield msg

    async def wait_closed(self) -> int | None:
        await self._closed_event.wait()
        return self.returncode

    async def close(
        self,
        *,
        flush_timeout: float = 2.0,
        terminate_timeout: float = 2.0,
    ) -> int | None:
        """Flush queued frames, cancel active handlers, and cleanly terminate the child."""
        if self._closed:
            return self.returncode
        self._closed = True

        for task in list(self._background_tasks):
            task.cancel()
        if self._background_tasks:
            await asyncio.gather(*self._background_tasks, return_exceptions=True)

        fut: asyncio.Future[int | None] = self._loop.create_future()

        def _on_done(code: int | None) -> None:
            def _resolve() -> None:
                self._eof = True
                if code is not None:
                    self._eof_returncode = code
                self._fail_pending_requests()
                self._incoming_ready.set()
                self._closed_event.set()
                if not fut.done():
                    fut.set_result(code)

            with contextlib.suppress(RuntimeError):
                self._loop.call_soon_threadsafe(_resolve)

        self._native.close_async(
            max(1, int(flush_timeout * 1000)),
            max(1, int(terminate_timeout * 1000)),
            _on_done,
        )
        return await asyncio.shield(fut)

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *args: object) -> None:
        await self.close()
