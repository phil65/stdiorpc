"""Fast Rust-backed framed stdio (NDJSON & Content-Length) and zero-copy JSON-RPC 2.0 core."""

from stdiorpc._core import is_windows_batch_path
from stdiorpc.channel import ChannelStats, Framing, StdioChannel
from stdiorpc.exceptions import (
    ChannelClosedError,
    FlushTimeoutError,
    ProcessExitError,
    RpcError,
    StdioError,
)
from stdiorpc.rpc import (
    IncomingRpcMessage,
    JsonRpcChannel,
    RpcHandler,
    RpcId,
    RpcNotification,
    RpcRequest,
    current_request_id,
)

__all__ = [
    "ChannelClosedError",
    "ChannelStats",
    "FlushTimeoutError",
    "Framing",
    "IncomingRpcMessage",
    "JsonRpcChannel",
    "ProcessExitError",
    "RpcError",
    "RpcHandler",
    "RpcId",
    "RpcNotification",
    "RpcRequest",
    "StdioChannel",
    "StdioError",
    "current_request_id",
    "is_windows_batch_path",
]
