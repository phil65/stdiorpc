from collections.abc import Callable, Mapping
from typing import Any, final

__all__ = [
    "EV_EOF",
    "EV_PROCESS_EXITED",
    "EV_SKIPPED",
    "EV_STDERR",
    "EV_WRITE_FAILED",
    "FRAMING_CONTENT_LENGTH",
    "FRAMING_NDJSON",
    "RPC_BATCH",
    "RPC_INVALID",
    "RPC_INVALID_ID_REQUEST",
    "RPC_INVALID_METHOD",
    "RPC_NOTIFICATION",
    "RPC_REQUEST",
    "RPC_RESPONSE_ERR",
    "RPC_RESPONSE_OK",
    "NativeChannel",
    "is_windows_batch_path",
    "terminate_process_groups",
]

FRAMING_NDJSON: int
FRAMING_CONTENT_LENGTH: int

EV_STDERR: int
EV_SKIPPED: int
EV_EOF: int
EV_PROCESS_EXITED: int
EV_WRITE_FAILED: int

RPC_NOTIFICATION: int
RPC_REQUEST: int
RPC_INVALID_ID_REQUEST: int
RPC_INVALID_METHOD: int
RPC_RESPONSE_OK: int
RPC_RESPONSE_ERR: int
RPC_BATCH: int
RPC_INVALID: int

def is_windows_batch_path(path: str) -> bool: ...
def terminate_process_groups(timeout_ms: int) -> int: ...

@final
class NativeChannel:
    @staticmethod
    def spawn(
        program: str,
        args: list[str],
        *,
        cwd: str | None = None,
        env: Mapping[str, str] | None = None,
        env_remove: list[str] | None = None,
        clear_env: bool = False,
        uid: int | None = None,
        gid: int | None = None,
        framing: int = ...,
        max_frame_bytes: int = ...,
        skip_non_json: bool = True,
        rpc_mode: bool = False,
        stderr_tail_lines: int = 200,
        emit_stderr_events: bool = False,
        max_incoming_frames: int = 4096,
        max_incoming_bytes: int = 67108864,
        record_path: str | None = None,
        kill_on_exit: bool = True,
        reject_windows_batch: bool = True,
        on_wake: Callable[[], None] | None = None,
    ) -> NativeChannel: ...

    @staticmethod
    def from_own_stdio(
        *,
        framing: int = ...,
        max_frame_bytes: int = ...,
        skip_non_json: bool = True,
        rpc_mode: bool = False,
        max_incoming_frames: int = 4096,
        max_incoming_bytes: int = 67108864,
        record_path: str | None = None,
        on_wake: Callable[[], None] | None = None,
    ) -> NativeChannel: ...

    @staticmethod
    def from_raw_fds(
        read_fd: int,
        write_fd: int,
        *,
        framing: int = ...,
        max_frame_bytes: int = ...,
        skip_non_json: bool = True,
        rpc_mode: bool = False,
        max_incoming_frames: int = 4096,
        max_incoming_bytes: int = 67108864,
        record_path: str | None = None,
        on_wake: Callable[[], None] | None = None,
    ) -> NativeChannel: ...

    def set_waker(self, on_wake: Callable[[], None] | None) -> None: ...
    def close_stdin(self) -> None: ...
    def send_nowait(self, payload: bytes) -> None: ...
    def send_rpc_request(
        self, id: int | str, method: str, params: bytes | None = None
    ) -> None: ...
    def send_rpc_notification(self, method: str, params: bytes | None = None) -> None: ...
    def send_rpc_response(self, id: int | float | str | None, result: bytes) -> None: ...
    def send_rpc_error(
        self, id: int | float | str | None, code: int, message: str, data: bytes | None = None
    ) -> None: ...
    def drain_control(
        self, max_items: int | None = None
    ) -> tuple[list[tuple[Any, ...]], bool]: ...
    def drain_batch(self, max_items: int = 64) -> tuple[list[Any], bool]: ...
    def flush_async(
        self, timeout_ms: int, on_done: Callable[[str | None, bool], None]
    ) -> None: ...
    def wait_async(
        self,
        timeout_ms: int | None,
        on_done: Callable[[int | None, str | None], None],
    ) -> None: ...
    def close_async(
        self,
        flush_timeout_ms: int,
        graceful_timeout_ms: int,
        terminate_timeout_ms: int,
        on_done: Callable[[int | None], None],
    ) -> None: ...
    def stderr_tail(self) -> list[str]: ...
    def stats(self) -> tuple[int, int, int, int, int, int]: ...
    @property
    def pid(self) -> int | None: ...
    @property
    def returncode(self) -> int | None: ...
    @property
    def closed(self) -> bool: ...
    @property
    def is_writable(self) -> bool: ...
    @property
    def stdin_closed(self) -> bool: ...
