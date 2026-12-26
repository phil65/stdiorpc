"""Layer 2: Zero-copy JSON-RPC 2.0 channel backed by Rust `stdiorpc._core`."""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import inspect
import json
import logging
import math
import os
import re
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextvars import ContextVar
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal, Self, TypeIs

from stdiorpc._core import (
    EV_EOF,
    EV_PROCESS_EXITED,
    EV_SKIPPED,
    EV_STDERR,
    EV_WRITE_FAILED,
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
from stdiorpc._notifications import NotificationOrder, current_notification
from stdiorpc.channel import (
    CONTROL_BATCH,
    ChannelStats,
    Framing,
    _native_closed,
    _normalize_command,
    _require_unix,
    _resolve_user,
    _split_env,
    _to_bytes,
    _weak_waker,
)
from stdiorpc.exceptions import (
    ChannelClosedError,
    FlushTimeoutError,
    ProcessExitError,
    RpcError,
)

logger = logging.getLogger(__name__)

RpcId = int | str
NotificationFilter = Callable[[str, bytes | None], bool]
OnAnsweredCallback = Callable[[bytes | None, RpcError | None], Any]
WireDirection = Literal["incoming", "outgoing"]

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


@dataclass(slots=True)
class _InflightRequest:
    task: asyncio.Task[None]
    responded: bool = False


IncomingRpcMessage = RpcRequest | RpcNotification
RpcHandler = Callable[[IncomingRpcMessage], Awaitable[bytes | str | None] | bytes | str | None]


_JSON_TOKEN = re.compile(rb'"(?:[^"\\]|\\.)*"|[{}\[\]:,"]|[^\s{}\[\]:,"]+', re.DOTALL)
_INTEGER = re.compile(rb"(-?\d+)(?:\.0+)?")

_PREVIEW_LIMIT = 256  # bytes, like the previews from Rust

# How long a request that couldn't be written waits for the end of the process to explain it. Rust
# reports the end within 0.6 s of the exit.
WRITE_ERROR_DELAY = 1.0


def _reset_rpc_context() -> None:
    current_request_id.set(None)
    current_notification.set(None)


def _is_valid_id(value: object) -> TypeIs[int | str]:
    return isinstance(value, str) or (isinstance(value, int) and not isinstance(value, bool))


def _extract_skipped_response_id(preview: bytes) -> int | None:
    """The id of a response of which only the beginning is known.

    A result can contain other ids, and some peers write it before the id.
    """
    tokens: list[bytes] = _JSON_TOKEN.findall(preview)
    if tokens[:1] != [b"{"]:
        return None
    req_id = None
    is_response = False
    depth = 0
    for i, token in enumerate(tokens):
        if token == b'"':  # cut off inside of a string
            break
        if token in (b"{", b"["):
            depth += 1
        elif token in (b"}", b"]"):
            depth -= 1
        elif depth == 1 and tokens[i + 1 : i + 2] == [b":"]:
            value, end = (*tokens[i + 2 : i + 4], b"", b"")[:2]
            if token == b'"method"':
                return None
            if token in (b'"result"', b'"error"'):
                is_response = True
            elif token == b'"id"' and end in (b",", b"}") and (match := _INTEGER.fullmatch(value)):
                req_id = int(match[1])
    return req_id if is_response else None


def _extract_invalid_response_id(raw: bytes) -> int | None:
    """The id of a response that can't be used. A JSON line of a log can have an `id`, too."""
    try:
        parsed = json.loads(raw)
    except Exception:
        return None
    if not isinstance(parsed, dict) or "method" in parsed:
        return None
    if parsed.keys().isdisjoint(("jsonrpc", "result", "error")):
        return None
    req_id = parsed.get("id")
    if isinstance(req_id, int) and not isinstance(req_id, bool):
        return req_id
    if isinstance(req_id, float) and math.isfinite(req_id) and req_id.is_integer():
        return int(req_id)
    return None


class JsonRpcChannel:
    """High-performance bidirectional JSON-RPC 2.0 channel over framed stdio.

    Rust parses only the JSON-RPC envelope (`id`, `method`, `result`/`error`) via zero-copy
    `RawValue` slicing; `params`, `result`, and `error` stay raw `bytes` so Pydantic
    `Model.model_validate_json(...)` parses directly from wire bytes in one native pass.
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
        max_frame_bytes: int = 16 * 1024 * 1024,
        on_stderr: Callable[[str], Any] | None = None,
        on_skipped: Callable[[str, bytes], Any] | None = None,
        on_handler_error: Callable[[BaseException], Any] | None = None,
    ) -> None:
        self._native = native
        self._loop = loop
        # Handlers and callbacks see the context variables of the code that opened the channel,
        # as those of asyncio's transports do. Each gets a copy: what it sets is not for the next
        # one. If the opener is a handler of another channel, its request is not theirs.
        self._context = contextvars.copy_context()
        self._context.run(_reset_rpc_context)
        self._handler = handler
        self._cancel_method = cancel_method
        self._cancel_id_key = "id" if cancel_method == "$/cancelRequest" else "requestId"
        self.strict_request_ids = strict_request_ids
        self.reject_batches = reject_batches
        self._max_frame_bytes = max_frame_bytes
        self._on_stderr = on_stderr
        self._on_skipped = on_skipped
        self._on_handler_error = on_handler_error

        self._next_id = 1
        self._pending_requests: dict[int, asyncio.Future[bytes]] = {}
        self._on_answered: dict[int, OnAnsweredCallback] = {}
        self._notifications = NotificationOrder(loop)
        # Request id -> number of the last notification before the answer.
        self._handled_before: dict[int, int] = {}
        self._inflight_handlers: dict[RpcId, _InflightRequest] = {}
        self._background_tasks: set[asyncio.Task[Any]] = set()

        self._incoming_queue: deque[IncomingRpcMessage] = deque()
        self._incoming_ready = asyncio.Event()
        self._closed_event = asyncio.Event()
        self._eof = False
        self._process_exited = False
        self._closed = False
        self._input_ended = False
        self._close_done: asyncio.Future[int | None] = loop.create_future()
        self._close_timeouts_ms = (0, 0, 0)
        self._stopping_handlers: set[asyncio.Task[Any]] = set()  # `close()` waits for these
        self._stopping_timer: asyncio.TimerHandle | None = None
        self._eof_returncode: int | None = None
        self._drain_scheduled = False

        self._native.set_waker(_weak_waker(self._on_readable, loop))
        self._on_readable()

    @classmethod
    def spawn(
        cls,
        command: str | Sequence[str],
        *,
        handler: RpcHandler | None = None,
        cwd: str | Path | None = None,
        env: Mapping[str, str | None] | None = None,
        clear_env: bool = False,
        user: str | int | None = None,
        framing: Framing = Framing.NDJSON,
        max_frame_bytes: int = 16 * 1024 * 1024,
        skip_non_json: bool = True,
        stderr_tail_lines: int = 200,
        cancel_method: str | None = "$/cancel_request",
        strict_request_ids: bool = False,
        reject_batches: bool = False,
        on_stderr: Callable[[str], Any] | None = None,
        on_skipped: Callable[[str, bytes], Any] | None = None,
        on_handler_error: Callable[[BaseException], Any] | None = None,
        max_incoming_frames: int = 4096,
        max_incoming_bytes: int = 64 * 1024 * 1024,
        record_path: str | Path | None = None,
        kill_on_exit: bool = True,
        reject_windows_batch: bool = True,
    ) -> JsonRpcChannel:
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
            max_frame_bytes=max_frame_bytes,
            on_stderr=on_stderr,
            on_skipped=on_skipped,
            on_handler_error=on_handler_error,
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
        on_handler_error: Callable[[BaseException], Any] | None = None,
        max_incoming_frames: int = 4096,
        max_incoming_bytes: int = 64 * 1024 * 1024,
        record_path: str | Path | None = None,
    ) -> JsonRpcChannel:
        _require_unix(f"{cls.__name__}.stdio")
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
            max_frame_bytes=max_frame_bytes,
            on_skipped=on_skipped,
            on_handler_error=on_handler_error,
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
        on_handler_error: Callable[[BaseException], Any] | None = None,
        max_incoming_frames: int = 4096,
        max_incoming_bytes: int = 64 * 1024 * 1024,
        record_path: str | Path | None = None,
    ) -> JsonRpcChannel:
        _require_unix(f"{cls.__name__}.from_fds")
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
            max_frame_bytes=max_frame_bytes,
            on_skipped=on_skipped,
            on_handler_error=on_handler_error,
        )

    def _drain_control(self, max_items: int | None = None) -> bool:
        """Call the callbacks for all events in the queue. Returns whether `max_items` left any."""
        items, has_more = self._native.drain_control(max_items)
        for item in items:
            tag = item[0]
            if tag == EV_STDERR and self._on_stderr is not None:
                try:
                    self._context.copy().run(self._on_stderr, item[1])
                except Exception:
                    logger.exception("JsonRpcChannel on_stderr callback failed")
            elif tag == EV_SKIPPED:
                self._handle_skipped_frame(item[1], item[2])
        return has_more

    def _report_skipped(self, reason: str, preview: bytes, *, warn: bool = False) -> None:
        if self._on_skipped is not None:
            try:
                self._context.copy().run(self._on_skipped, reason, preview)
            except Exception:
                logger.exception("JsonRpcChannel on_skipped callback failed")
        elif warn:
            logger.warning("JsonRpcChannel skipped frame (%s): %r", reason, preview)

    def _handle_skipped_frame(self, reason: str, preview: bytes) -> None:
        matched = False
        if reason in ("oversized", "invalid_utf8"):
            req_id = _extract_skipped_response_id(preview)
            if req_id is not None and req_id in self._pending_requests:
                matched = True
                if reason == "oversized":
                    detail = (
                        f"Response skipped (oversized, exceeds "
                        f"max_frame_bytes={self._max_frame_bytes})"
                    )
                else:
                    detail = f"Response skipped ({reason}); max_frame_bytes={self._max_frame_bytes}"
                self._resolve_response(req_id, None, RpcError.internal_error(detail))
        # Other output on stdout, such as the banner of a server, is skipped by design.
        warn = not matched and reason in ("oversized", "invalid_utf8")
        self._report_skipped(reason, preview, warn=warn)

    def _on_readable(self) -> None:
        self._drain_scheduled = False
        more_control = self._drain_control(CONTROL_BATCH)
        items, has_more = self._native.drain_batch(128)
        for item in items:
            # One failing message must not lose the rest of the batch (or stall the queue:
            # Rust only wakes us again once we drained it).
            try:
                self._context.copy().run(self._dispatch_native_event, item)
            except Exception:
                logger.exception("JsonRpcChannel failed to dispatch an incoming message")
        if (more_control or (has_more and not self._eof)) and not self._drain_scheduled:
            self._drain_scheduled = True
            self._loop.call_soon(self._on_readable)

    def _dispatch_native_event(self, item: tuple[Any, ...]) -> None:
        tag = item[0]
        if tag == RPC_NOTIFICATION:
            if self._closed:
                return
            method: str = item[2]
            params: bytes | None = item[3]
            if self._handler is not None and self._cancel_method and method == self._cancel_method:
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
            if not self._is_own_id(req_id, "result", result_bytes):
                return
            self._resolve_response(req_id, result_bytes, None)
            return

        if tag == RPC_RESPONSE_ERR:
            req_id = item[1]
            error_bytes: bytes = item[3]
            if not self._is_own_id(req_id, "error", error_bytes):
                return
            self._resolve_response(req_id, None, RpcError.from_raw_json(error_bytes))
            return

        if tag == RPC_REQUEST:
            req_id = item[1]
            method = item[2]
            params = item[3]
            if self.strict_request_ids and not _is_valid_id(req_id):
                self._safe_send_error(None, -32600, "Invalid Request: id must be int or str")
                return
            if self._closed:
                self._safe_send_error(req_id, -32800, "Request cancelled")
                return
            req = RpcRequest(id=req_id, method=method, params=params)
            if self._handler is not None:
                self._spawn_request_handler(req)
            else:
                self._incoming_queue.append(req)
                self._incoming_ready.set()
            return

        if tag == RPC_INVALID_ID_REQUEST:
            msg_text = (
                "Invalid Request: id must be int or str"
                if self.strict_request_ids
                else "Invalid Request: invalid id"
            )
            self._safe_send_error(None, -32600, msg_text)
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
            if self.reject_batches:
                self._safe_send_error(None, -32600, "Invalid Request: JSON-RPC batches unsupported")
            return

        if tag == EV_WRITE_FAILED:
            self._on_write_failed(item[1], item[2])
            return

        if tag == EV_PROCESS_EXITED:
            self._drain_control()
            self._process_exited = True
            if item[1] is not None:
                self._eof_returncode = item[1]
            self._fail_pending_requests()
            return

        if tag == EV_EOF:
            self._drain_control()
            self._eof = True
            self._eof_returncode = item[1]
            self._fail_pending_requests()
            self._incoming_ready.set()
            self._closed_event.set()
            return

        if tag == RPC_INVALID:
            raw: bytes = item[3]
            req_id = _extract_invalid_response_id(raw)
            if req_id is not None:
                self._resolve_response(req_id, None, RpcError.internal_error("Invalid response"))
            self._report_skipped("invalid_rpc", raw)

    def _is_own_id(self, req_id: Any, kind: str, raw: bytes) -> bool:
        """Report a response to no request of ours: a peer that can't read one sends id `null`."""
        if isinstance(req_id, int) and not isinstance(req_id, bool):
            return True
        preview = f'{{"id":{json.dumps(req_id)},"{kind}":'.encode() + raw[:_PREVIEW_LIMIT] + b"}"
        self._report_skipped("unknown_id", preview[:_PREVIEW_LIMIT], warn=True)
        return False

    def _resolve_response(
        self, req_id: int, result: bytes | None, err: RpcError | None
    ) -> None:
        fut = self._pending_requests.pop(req_id, None)
        on_answered = self._on_answered.pop(req_id, None)
        if fut is None or fut.done():
            return
        if on_answered is not None:
            try:
                on_answered(result, err)
            except Exception:
                logger.exception("JsonRpcChannel on_answered callback failed")
        if self._notifications:
            self._handled_before[req_id] = self._notifications.received
        if err is not None:
            fut.set_exception(err)
        else:
            fut.set_result(result if result is not None else b"null")

    def _on_write_failed(self, request_ids: list[Any], error: str) -> None:
        """Fail requests that were not sent, or not completely.

        Writing to a process that has just failed ends before its exit code and stderr are known.
        They say more than "Broken pipe", so its end gets the chance to fail the requests first.
        """
        if self.pid is None or self._closed:
            self._fail_write_requests(request_ids, error)
        else:
            self._loop.call_later(WRITE_ERROR_DELAY, self._fail_write_requests, request_ids, error)

    def _fail_write_requests(self, request_ids: list[Any], error: str) -> None:
        exc = self._lost_peer_error(error)
        for req_id in request_ids:
            if not isinstance(req_id, int) or isinstance(req_id, bool):
                continue
            fut = self._pending_requests.pop(req_id, None)
            self._on_answered.pop(req_id, None)
            if fut is not None and not fut.done():
                fut.set_exception(exc)

    def _fail_pending_requests(self) -> None:
        if not self._pending_requests:
            return
        exc = self._lost_peer_error("Connection closed: peer sent EOF")
        for fut in list(self._pending_requests.values()):
            if not fut.done():
                fut.set_exception(exc)
        self._pending_requests.clear()
        self._on_answered.clear()

    def _lost_peer_error(self, reason: str) -> ChannelClosedError:
        """The error for requests in flight: `reason`, unless the process failed."""
        if code := self.returncode:
            return ProcessExitError(
                "Peer exited while request was in flight",
                returncode=code,
                stderr_tail=self.stderr_tail,
            )
        return ChannelClosedError(reason)

    def _handle_cancel_notification(self, params: bytes | None) -> None:
        if not params:
            return
        try:
            parsed = json.loads(params)
        except Exception:
            return
        if not isinstance(parsed, dict):
            return
        target_id = parsed.get(self._cancel_id_key)
        # Without `strict_request_ids`, 1.5 is an id, too.
        if not _is_valid_id(target_id) and not isinstance(target_id, float):
            return
        # Unknown or already-completed request IDs are ignored per JSON-RPC / ACP spec.
        entry = self._inflight_handlers.get(target_id)
        if entry is not None:
            entry.task.cancel()

    def _report_handler_error(self, exc: BaseException) -> None:
        if self._on_handler_error is not None:
            try:
                self._on_handler_error(exc)
            except Exception:
                logger.exception("JsonRpcChannel on_handler_error callback failed")
        else:
            logger.exception("Unhandled error in notification handler", exc_info=exc)

    def _track_task(self, task: asyncio.Task[Any]) -> None:
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)

    def _spawn_notification_handler(self, notif: RpcNotification) -> None:
        handler = self._handler
        assert handler is not None
        try:
            res = handler(notif)
        except Exception as exc:
            self._report_handler_error(exc)
            return
        if not inspect.isawaitable(res):
            return

        notification = self._notifications.add(notif.method, notif.params)

        async def _runner() -> None:
            token = current_notification.set(notification)
            try:
                await res
            except asyncio.CancelledError:
                pass
            except Exception as exc:
                self._report_handler_error(exc)
            finally:
                current_notification.reset(token)

        def _on_done(_: asyncio.Task[None]) -> None:
            # Not in `_runner`: a task cancelled before its first step never runs any of it.
            if inspect.iscoroutine(res):
                res.close()
            self._notifications.finish(notification)

        task = self._loop.create_task(_runner(), name=f"stdiorpc.notif.{notif.method}")
        task.add_done_callback(_on_done)
        self._track_task(task)

    def _spawn_request_handler(self, req: RpcRequest) -> None:
        handler = self._handler
        assert handler is not None
        req_id = req.id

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
            self._send_handler_result(req_id, req.method, res)
            return

        state: _InflightRequest | None = None

        async def _runner() -> None:
            inner_token = current_request_id.set(req_id)
            try:
                awaited = await res
            except asyncio.CancelledError:
                if state is not None:
                    state.responded = True
                self._safe_send_error(req_id, -32800, "Request cancelled")
                raise
            except RpcError as exc:
                if state is not None:
                    state.responded = True
                self._safe_send_error(req_id, exc.code, exc.message, exc.data)
            except Exception as exc:
                if state is not None:
                    state.responded = True
                self._safe_send_error(req_id, -32603, f"Internal error: {exc}")
            else:
                if state is not None:
                    state.responded = True
                self._send_handler_result(req_id, req.method, awaited)
            finally:
                current_request_id.reset(inner_token)

        task = self._loop.create_task(_runner(), name=f"stdiorpc.req.{req.method}")
        state = _InflightRequest(task=task)
        if req_id is not None:
            self._inflight_handlers[req_id] = state

        def _on_done(done_task: asyncio.Task[None]) -> None:
            if req_id is not None and self._inflight_handlers.get(req_id) is state:
                del self._inflight_handlers[req_id]
            # Handles same-chunk cancellation where `task.cancel()` ran before `_runner` entered
            # its `try` block, guaranteeing the peer still receives `-32800`.
            if done_task.cancelled() and not state.responded:
                if inspect.iscoroutine(res):
                    res.close()
                state.responded = True
                self._safe_send_error(req_id, -32800, "Request cancelled")

        task.add_done_callback(_on_done)
        self._track_task(task)

    def _send_handler_result(self, req_id: RpcId | None, method: str, result: object) -> None:
        if result is None:
            result = b"null"
        if not isinstance(result, bytes | bytearray | memoryview | str):
            # `bytes(42)` would put 42 NUL bytes on the wire, `bytes(dict)` raises.
            logger.error(
                "JsonRpcChannel handler for %r returned %s, expected bytes, str or None",
                method,
                type(result).__name__,
            )
            self._safe_send_error(
                req_id, -32603, f"Internal error: handler returned {type(result).__name__}"
            )
            return
        try:
            self.respond(req_id, _to_bytes(result))
        except ChannelClosedError:
            pass
        except Exception as exc:
            logger.exception("JsonRpcChannel failed to encode/send result for %r", method)
            self._safe_send_error(req_id, -32603, f"Internal error: {exc}")

    def _safe_send_error(
        self,
        request_id: RpcId | None,
        code: int,
        message: str,
        data: object = None,
    ) -> None:
        """Send an error, in any case: without an answer, the peer waits forever."""
        # Exceptions don't check their arguments: `RpcError(1, None)` is possible.
        message = str(message).encode(errors="backslashreplace").decode()
        with contextlib.suppress(ChannelClosedError):
            if data is not None:
                try:
                    if not isinstance(data, bytes | bytearray | memoryview | str):
                        # `bytes(42)` would be 42 NUL bytes
                        raise TypeError(f"Expected JSON as bytes or str, got {type(data).__name__}")
                    self.respond_error(request_id, code, message, data)
                    return
                except ChannelClosedError:
                    raise
                except Exception:
                    logger.exception("JsonRpcChannel sends an error without its data")
            try:
                self.respond_error(request_id, code, message)
            except ChannelClosedError:
                raise
            except Exception:
                logger.exception("JsonRpcChannel can't send error %r, %r", code, message)
                self.respond_error(request_id, -32603, "Internal error")

    @property
    def pid(self) -> int | None:
        return self._native.pid

    @property
    def returncode(self) -> int | None:
        code = self._native.returncode
        return code if code is not None else self._eof_returncode

    @property
    def closed(self) -> bool:
        return self._closed or self._eof or self._process_exited or self._native.closed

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
        """Half-close stdin (flush queued frames & send EOF) while keeping stdout active."""
        self._input_ended = True
        self._native.close_stdin()

    async def request(
        self,
        method: str,
        params: bytes | bytearray | memoryview | str | None = None,
        *,
        on_answered: OnAnsweredCallback | None = None,
    ) -> bytes:
        """Send a JSON-RPC request and return raw UTF-8 `result` bytes.

        Preserves notification-before-response ordering and sends `$/cancel_request`
        synchronously if the awaiting task is cancelled.
        """
        if self.closed:
            code = self.returncode
            if not self._closed and code:
                raise ProcessExitError(
                    "Peer exited", returncode=code, stderr_tail=self.stderr_tail
                )
            raise ChannelClosedError("Connection is closed")
        params_bytes = _to_bytes(params) if params is not None else None
        req_id = self._next_id
        self._next_id += 1
        fut: asyncio.Future[bytes] = self._loop.create_future()
        self._pending_requests[req_id] = fut
        if on_answered is not None:
            self._on_answered[req_id] = on_answered
        try:
            self._native.send_rpc_request(req_id, method, params_bytes)
        except ConnectionError as exc:
            if self._input_ended or self.pid is None:
                self._pending_requests.pop(req_id, None)
                self._on_answered.pop(req_id, None)
                raise ChannelClosedError(str(exc)) from exc
            self._on_write_failed([req_id], str(exc))
        except BaseException:
            self._pending_requests.pop(req_id, None)
            self._on_answered.pop(req_id, None)
            raise

        try:
            result = await fut
        except asyncio.CancelledError:
            self._pending_requests.pop(req_id, None)
            self._on_answered.pop(req_id, None)
            self._handled_before.pop(req_id, None)
            if self._cancel_method and not self.closed:
                cancel_params = f'{{"{self._cancel_id_key}":{req_id}}}'.encode()
                with contextlib.suppress(ConnectionError):
                    self._native.send_rpc_notification(self._cancel_method, cancel_params)
            raise
        finally:
            if (before := self._handled_before.pop(req_id, None)) is not None:
                await self._notifications.wait(before)
        return result

    async def wait_for_notifications(self, select: NotificationFilter | None = None) -> None:
        """Wait until matching in-flight notification handlers finish."""
        await self._notifications.wait(select=select)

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
        """Wait until all queued outgoing RPC frames have been written to the OS pipe.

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
        # One at a time: a batch held here would be lost when the consumer leaves the loop.
        while batch := await self.incoming_batch(1):
            yield batch[0]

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
        await self._closed_event.wait()
        self._drain_control()
        return self.returncode

    async def serve(self) -> int | None:
        """Handle messages until the peer closes its output and all running handlers are done.

        `close()`, also at the end of `async with`, cancels the handlers instead, so a peer that
        closes its output after its last request would get no answer to it. The answers are
        written when this returns, however slowly the peer reads them. Handlers that may never
        end need a time limit of their own.
        """
        returncode = await self.wait_closed()
        current = asyncio.current_task()
        while True:
            handlers = self._background_tasks - {current}
            try:
                await self.flush()
            except FlushTimeoutError:
                if not handlers:
                    continue  # the peer is slow
            except ChannelClosedError:
                break  # nobody reads the answers, so there is nothing to wait for
            if not handlers:
                break
            await asyncio.wait(handlers, return_when=asyncio.FIRST_COMPLETED)
        return returncode

    async def close(
        self,
        *,
        flush_timeout: float = 2.0,
        graceful_timeout: float = 1.0,
        terminate_timeout: float = 2.0,
    ) -> int | None:
        """Flush queued frames, cancel active handlers, and cleanly terminate the child.

        Every call returns the exit code once the channel is closed; the timeouts of the first
        one apply. Cancelling a call doesn't stop the closing. Handlers get `flush_timeout`
        seconds to finish. Works from any event loop, also when the channel's own loop is
        closed, but doesn't wait for the handlers from another one.
        """
        other_loop = asyncio.get_running_loop() is not self._loop
        current = asyncio.current_task()
        if not self._closed:
            self._close_timeouts_ms = (
                max(1, int(flush_timeout * 1000)),
                max(1, int(graceful_timeout * 1000)),
                max(1, int(terminate_timeout * 1000)),
            )
            self._closed = True
            # Exclude the calling task so a handler calling `await rpc.close()` never self-cancels.
            handlers = {t for t in self._background_tasks if t is not current}
            if other_loop:
                for task in handlers:
                    with contextlib.suppress(RuntimeError):  # the channel's loop is closed
                        self._loop.call_soon_threadsafe(task.cancel)
            else:
                self._stopping_handlers = handlers
                for task in handlers:
                    task.cancel()
                    task.add_done_callback(self._on_handler_stopped)
                self._stopping_timer = self._loop.call_later(flush_timeout, self._close_native)
        if other_loop:
            # The channel's loop may never run again, so nothing here may depend on it.
            self._close_native()
            return await _native_closed(self._native, self._close_timeouts_ms)
        # A handler that calls `close()` while it is being stopped must not wait for itself.
        self._on_handler_stopped(current)
        return await asyncio.shield(self._close_done)

    def _on_handler_stopped(self, task: asyncio.Task[Any] | None) -> None:
        """Go on with `close()` once it waits for no other handler."""
        if task is not None:
            self._stopping_handlers.discard(task)
        if not self._stopping_handlers and not self._close_done.done():
            self._close_native()

    def _close_native(self) -> None:
        """End the child. A repeated call is answered together with the first one."""
        self._stopping_handlers.clear()
        if self._stopping_timer is not None:
            self._stopping_timer.cancel()

        def _on_done(code: int | None) -> None:
            def _resolve() -> None:
                self._drain_control()
                self._eof = True
                if code is not None:
                    self._eof_returncode = code
                self._fail_pending_requests()
                self._incoming_ready.set()
                self._closed_event.set()
                if not self._close_done.done():
                    self._close_done.set_result(code)

            with contextlib.suppress(RuntimeError):
                self._loop.call_soon_threadsafe(_resolve)

        self._native.close_async(*self._close_timeouts_ms, _on_done)

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *args: object) -> None:
        await self.close()
