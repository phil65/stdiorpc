"""Handlers and callbacks run in the context of the code that opened the channel."""

from __future__ import annotations

import asyncio
import gc
import os
import sys
import weakref
from contextvars import ContextVar
from typing import Any

import pytest
from stdiorpc import (
    JsonRpcChannel,
    RpcNotification,
    RpcRequest,
    StdioChannel,
    current_request_id,
)

unix_only = pytest.mark.skipif(sys.platform == "win32", reason="Unix pipes")

user: ContextVar[object] = ContextVar("user", default="nobody")

PEER = """
import sys
print("log", file=sys.stderr, flush=True)
print("no JSON", flush=True)
print('{"method":"async"}', flush=True)
print('{"id":1,"method":"sync"}', flush=True)
print('{"id":2,"method":"async"}', flush=True)
for _ in range(2):
    sys.stdin.readline()
"""


@pytest.mark.parametrize("channel_type", [StdioChannel, JsonRpcChannel])
async def test_callbacks_and_handlers_see_the_context_of_the_opener(
    channel_type: type[StdioChannel | JsonRpcChannel],
) -> None:
    seen: dict[str, object] = {}

    def record(name: str) -> None:
        seen[name] = user.get()
        user.set(f"set in {name}")  # must not be seen by the others

    async def handle_async(msg: RpcRequest | RpcNotification) -> bytes:
        record(type(msg).__name__)
        return b"1"

    def handler(msg: RpcRequest | RpcNotification) -> Any:
        if msg.method == "async":
            return handle_async(msg)
        record("sync")
        return b"1"

    async def open_channel() -> StdioChannel | JsonRpcChannel:
        user.set("Ann")
        kwargs: dict[str, Any] = {"handler": handler} if channel_type is JsonRpcChannel else {}
        return channel_type.spawn(
            [sys.executable, "-c", PEER],
            on_stderr=lambda _line: record("on_stderr"),
            on_skipped=lambda _reason, _preview: record("on_skipped"),
            **kwargs,
        )

    async with await asyncio.create_task(open_channel()) as channel:
        assert user.get() == "nobody"
        if isinstance(channel, JsonRpcChannel):
            assert await channel.wait(timeout=20.0) == 0
            expected = {"on_stderr", "on_skipped", "RpcNotification", "sync", "RpcRequest"}
        else:
            for _ in range(3):
                assert await channel.recv() is not None
            expected = {"on_stderr", "on_skipped"}
            while "on_stderr" not in seen:
                await asyncio.sleep(0.001)
    assert seen == dict.fromkeys(expected, "Ann")


@unix_only
async def test_channel_opened_in_a_handler_does_not_see_its_request() -> None:
    ids: list[object] = []
    a_r, b_w = os.pipe()
    b_r, a_w = os.pipe()

    async def inner(_msg: RpcRequest | RpcNotification) -> bytes:
        ids.append(current_request_id.get())
        return b"1"

    async def outer(_msg: RpcRequest | RpcNotification) -> bytes:
        ids.append(current_request_id.get())
        async with JsonRpcChannel.from_fds(a_r, a_w, handler=inner):
            os.write(b_w, b'{"method":"n"}\n')
            while len(ids) < 2:
                await asyncio.sleep(0.001)
        return b"1"

    c_r, d_w = os.pipe()
    d_r, c_w = os.pipe()
    try:
        async with (
            JsonRpcChannel.from_fds(c_r, c_w) as client,
            JsonRpcChannel.from_fds(d_r, d_w, handler=outer),
        ):
            assert await asyncio.wait_for(client.request("m"), timeout=10.0) == b"1"
    finally:
        for fd in (a_r, a_w, b_r, b_w, c_r, c_w, d_r, d_w):
            os.close(fd)
    assert ids == [1, None]


async def test_channel_whose_context_refers_to_it_is_collected() -> None:
    holder: list[object] = []

    def open_channel() -> weakref.ref[StdioChannel]:
        user.set(holder)
        channel = StdioChannel.spawn([sys.executable, "-c", "input()"])
        holder.append(channel)
        return weakref.ref(channel)

    ref = open_channel()
    holder = []
    user.set("nobody")
    gc.collect()
    assert ref() is None
