"""Answers of a `JsonRpcChannel` that must not be lost, and requests that are cancelled."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import sys
from collections.abc import AsyncGenerator
from typing import Any

import pytest
from stdiorpc import (
    JsonRpcChannel,
    RpcError,
    RpcNotification,
    RpcRequest,
)

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="Unix pipes")

TIMEOUT = 5.0


class Peer:
    """The other end of a channel, with plain pipes."""

    def __init__(self, read_fd: int, write_fd: int) -> None:
        self.read_fd = read_fd
        self.write_fd = write_fd
        self._rest = b""

    def write(self, *messages: dict[str, Any] | str) -> None:
        for message in messages:
            text = message if isinstance(message, str) else json.dumps(message)
            os.write(self.write_fd, text.encode() + b"\n")

    async def read(self) -> dict[str, Any]:
        while b"\n" not in self._rest:
            self._rest += await asyncio.wait_for(
                asyncio.to_thread(os.read, self.read_fd, 65536), timeout=TIMEOUT
            )
        line, _, self._rest = self._rest.partition(b"\n")
        return json.loads(line)


@contextlib.asynccontextmanager
async def _open(**kwargs: Any) -> AsyncGenerator[tuple[JsonRpcChannel, Peer]]:
    a_r, b_w = os.pipe()
    b_r, a_w = os.pipe()
    channel = JsonRpcChannel.from_fds(a_r, a_w, **kwargs)
    os.close(a_r)
    os.close(a_w)
    try:
        async with channel:
            yield channel, Peer(b_r, b_w)
    finally:
        os.close(b_r)
        os.close(b_w)


async def _bounded[T](task: asyncio.Task[T]) -> T:
    return await asyncio.wait_for(task, timeout=TIMEOUT)


class _Broken:
    """What a handler does for each method."""

    not_utf8 = "caf\udce9.txt"  # a file name as `os.listdir()` returns it

    def __call__(self, msg: RpcRequest | RpcNotification) -> str:
        match msg.method:
            case "result":
                return json.dumps(self.not_utf8, ensure_ascii=False)
            case "exception":
                raise FileNotFoundError(self.not_utf8)
            case "message":
                raise RpcError(7, self.not_utf8)
            case "code":
                raise RpcError(2**70, "too big")
            case data:
                values: dict[str, Any] = {"dict": {"a": 1}, "text": "no JSON", "nan": "[NaN]"}
                values["bytes"] = b"\xff"
                values["int"] = 5
                raise RpcError(7, "with data", values[data])


@pytest.mark.parametrize("use_async", [False, True])
@pytest.mark.parametrize(
    ("method", "code", "message"),
    [
        ("result", -32603, "Internal error: 'utf-8' codec can't encode character"),
        ("exception", -32603, r"Internal error: caf\udce9.txt"),
        ("message", 7, r"caf\udce9.txt"),
        ("code", -32603, "Internal error"),
        *((data, 7, "with data") for data in ("dict", "text", "nan", "bytes", "int")),
    ],
)
async def test_answer_that_cannot_be_encoded(
    method: str, code: int, message: str, use_async: bool
) -> None:
    handle = _Broken()

    async def handle_async(msg: RpcRequest | RpcNotification) -> str:
        return handle(msg)

    async with _open(handler=handle_async if use_async else handle) as (_, peer):
        peer.write({"id": 1, "method": method})
        answer = await peer.read()
        assert answer["id"] == 1
        assert answer["error"]["code"] == code
        assert answer["error"]["message"].startswith(message)
        assert "data" not in answer["error"]
