"""Exceptions raised by stdiorpc channels."""

from __future__ import annotations

import json
from typing import Any


class StdioError(Exception):
    """Base exception for stdiorpc."""


class ChannelClosedError(StdioError, ConnectionError):
    """Raised when sending on or waiting for a closed/disconnected channel."""


class FlushTimeoutError(StdioError, TimeoutError):
    """Raised when queued messages aren't written in time; the channel stays open."""


class ProcessExitError(ChannelClosedError):
    """Raised when a managed subprocess exits unexpectedly with captured stderr tail."""

    def __init__(
        self,
        message: str,
        *,
        returncode: int | None = None,
        stderr_tail: list[str] | None = None,
    ) -> None:
        self.returncode = returncode
        self.stderr_tail = list(stderr_tail) if stderr_tail else []
        detail = message
        if returncode is not None:
            detail = f"{detail} (exit code {returncode})"
        if self.stderr_tail:
            tail_preview = "\n".join(self.stderr_tail[-10:])
            detail = f"{detail}\nstderr tail:\n{tail_preview}"
        super().__init__(detail)


class RpcError(StdioError):
    """JSON-RPC 2.0 error returned by the peer or raised by a local request handler."""

    def __init__(
        self,
        code: int,
        message: str,
        data: bytes | None = None,
        *,
        raw_error: bytes | None = None,
    ) -> None:
        self.code = code
        self.message = message
        self.data = data
        self.raw_error = raw_error
        super().__init__(f"JSON-RPC error {code}: {message}")

    @classmethod
    def from_raw_json(cls, raw: bytes) -> RpcError:
        """Build an `RpcError` from a raw JSON-RPC error object slice."""
        try:
            parsed = json.loads(raw)
        except Exception:
            return cls(-32603, "Malformed JSON-RPC error object", raw_error=raw)
        if not isinstance(parsed, dict):
            return cls(-32603, "Non-object JSON-RPC error", raw_error=raw)
        code = parsed.get("code")
        code_int = code if isinstance(code, int) and not isinstance(code, bool) else -32603
        msg = parsed.get("message")
        msg_str = msg if isinstance(msg, str) else "Unknown error"
        data_val = parsed.get("data")
        data_bytes = (
            json.dumps(data_val, separators=(",", ":")).encode()
            if data_val is not None
            else None
        )
        return cls(code_int, msg_str, data=data_bytes, raw_error=raw)

    def parsed_data(self) -> Any:
        """Decode `data` from JSON bytes on demand, or return `None`."""
        return json.loads(self.data) if self.data is not None else None

    @classmethod
    def invalid_request(
        cls, message: str = "Invalid Request", data: bytes | None = None
    ) -> RpcError:
        return cls(-32600, message, data=data)

    @classmethod
    def method_not_found(cls, method: str) -> RpcError:
        return cls(-32601, f"Method not found: {method}")

    @classmethod
    def invalid_params(cls, message: str = "Invalid params", data: bytes | None = None) -> RpcError:
        return cls(-32602, message, data=data)

    @classmethod
    def internal_error(cls, message: str = "Internal error", data: bytes | None = None) -> RpcError:
        return cls(-32603, message, data=data)

    @classmethod
    def request_cancelled(cls, message: str = "Request cancelled") -> RpcError:
        return cls(-32800, message)
