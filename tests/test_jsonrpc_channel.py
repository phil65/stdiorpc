"""Tests for Layer 2: JsonRpcChannel (correlation, ordering barrier, cancel, ACP v2 rules)."""

from __future__ import annotations

import asyncio
import json
import os

import pytest
from stdiorpc import (
    Framing,
    JsonRpcChannel,
    ProcessExitError,
    RpcError,
    RpcNotification,
    RpcRequest,
    current_request_id,
)


def _pipe_pair(
    *,
    left_kwargs: dict | None = None,
    right_kwargs: dict | None = None,
) -> tuple[JsonRpcChannel, JsonRpcChannel]:
    a_r, b_w = os.pipe()
    b_r, a_w = os.pipe()
    try:
        left = JsonRpcChannel.from_fds(a_r, a_w, **(left_kwargs or {}))
        right = JsonRpcChannel.from_fds(b_r, b_w, **(right_kwargs or {}))
        return left, right
    finally:
        for fd in (a_r, a_w, b_r, b_w):
            os.close(fd)


async def test_bidirectional_rpc_raw_bytes_roundtrip() -> None:
    seen_req_ids: list[int | str | None] = []

    async def server_handler(msg: RpcRequest | RpcNotification) -> bytes | None:
        if isinstance(msg, RpcRequest):
            seen_req_ids.append(current_request_id.get())
            if msg.method == "echo":
                return msg.params or b"null"
            if msg.method == "fail":
                raise RpcError.invalid_params("bad input", data=b'{"field":"x"}')
            raise RpcError.method_not_found(msg.method)
        return None

    client, server = _pipe_pair(right_kwargs={"handler": server_handler})
    async with client, server:
        raw = await client.request("echo", b'{"n":42,"nested":[1,2]}')
        assert raw == b'{"n":42,"nested":[1,2]}'
        assert seen_req_ids == [1]

        with pytest.raises(RpcError) as exc_info:
            await client.request("fail", b"{}")
        assert exc_info.value.code == -32602
        assert exc_info.value.parsed_data() == {"field": "x"}


async def test_notification_before_response_ordering_barrier() -> None:
    """A request must only return after notifications received before its response finish."""
    events: list[str] = []
    release_notif = asyncio.Event()

    async def client_handler(msg: RpcRequest | RpcNotification) -> None:
        if isinstance(msg, RpcNotification) and msg.method == "session/update":
            await release_notif.wait()
            events.append("notif_done")

    async def server_handler(msg: RpcRequest | RpcNotification) -> bytes | None:
        if isinstance(msg, RpcRequest) and msg.method == "prompt":
            server.notify("session/update", b'{"chunk":"hello"}')
            return b'{"stopReason":"end_turn"}'
        return None

    client, server = _pipe_pair(
        left_kwargs={"handler": client_handler},
        right_kwargs={"handler": server_handler},
    )
    async with client, server:
        req_task = asyncio.create_task(client.request("prompt", b"{}"))
        await asyncio.sleep(0.03)
        # Response arrived on the wire, but client must still wait for the earlier notification.
        assert not req_task.done()
        release_notif.set()
        res = await req_task
        assert res == b'{"stopReason":"end_turn"}'
        events.append("after_request")

    assert events == ["notif_done", "after_request"]


async def test_notification_handler_can_issue_request_without_deadlock() -> None:
    async def client_handler(msg: RpcRequest | RpcNotification) -> None:
        if isinstance(msg, RpcNotification) and msg.method == "trigger":
            pong = await client.request("ping")
            assert pong == b'"pong"'

    async def server_handler(msg: RpcRequest | RpcNotification) -> bytes | None:
        if isinstance(msg, RpcRequest) and msg.method == "ping":
            return b'"pong"'
        return None

    client, server = _pipe_pair(
        left_kwargs={"handler": client_handler},
        right_kwargs={"handler": server_handler},
    )
    async with client, server:
        server.notify("trigger")
        await asyncio.sleep(0.05)
        await client.wait_for_notifications()


async def test_cancel_request_propagates_and_cancels_server_handler() -> None:
    started = asyncio.Event()
    cancelled = asyncio.Event()

    async def server_handler(msg: RpcRequest | RpcNotification) -> bytes | None:
        if isinstance(msg, RpcRequest) and msg.method == "slow":
            started.set()
            try:
                await asyncio.sleep(10)
            except asyncio.CancelledError:
                cancelled.set()
                raise
        return b"null"

    client, server = _pipe_pair(right_kwargs={"handler": server_handler})
    async with client, server:
        task = asyncio.create_task(client.request("slow"))
        await asyncio.wait_for(started.wait(), timeout=2.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await asyncio.wait_for(cancelled.wait(), timeout=2.0)


async def test_pull_mode_and_content_length_lsp() -> None:
    client, server = _pipe_pair(
        left_kwargs={"framing": Framing.CONTENT_LENGTH},
        right_kwargs={"framing": Framing.CONTENT_LENGTH},
    )
    async with client, server:

        async def serve_once() -> None:
            async for msg in server.incoming():
                if isinstance(msg, RpcRequest):
                    server.respond(msg.id, b'{"contents":"hover docs"}')
                    break

        srv_task = asyncio.create_task(serve_once())
        res = await client.request("textDocument/hover", b'{"line":3}')
        assert res == b'{"contents":"hover docs"}'
        await srv_task


async def test_acp_v2_reject_batches_and_strict_ids() -> None:
    a_r, b_w = os.pipe()
    b_r, a_w = os.pipe()
    try:
        server = JsonRpcChannel.from_fds(
            b_r,
            b_w,
            handler=lambda m: b'{"ok":true}',
            strict_request_ids=True,
            reject_batches=True,
        )
        os.close(b_r)
        os.close(b_w)
        b_r = b_w = -1

        async with server:
            # Send a batch and a bool-ID request directly over raw pipe
            os.write(
                a_w,
                b'[{"jsonrpc":"2.0","id":1,"method":"ping"}]\n'
                b'{"jsonrpc":"2.0","id":true,"method":"ping"}\n'
                b'{"jsonrpc":"2.0","id":2,"method":123}\n',
            )
            await asyncio.sleep(0.05)
            raw = os.read(a_r, 4096).decode()
            lines = [json.loads(line) for line in raw.strip().splitlines()]
            assert len(lines) == 3
            assert all(line["error"]["code"] == -32600 for line in lines)
            assert lines[2]["id"] == 2
    finally:
        for fd in (a_r, a_w, b_r, b_w):
            if fd >= 0:
                os.close(fd)


async def test_process_exit_error_includes_stderr_tail() -> None:
    import sys

    script = (
        "import sys\n"
        "sys.stdin.readline()\n"
        "print('fatal: invalid API key', file=sys.stderr, flush=True)\n"
        "sys.exit(3)\n"
    )
    async with JsonRpcChannel.spawn([sys.executable, "-u", "-c", script]) as rpc:
        with pytest.raises(ProcessExitError) as exc_info:
            await rpc.request("initialize", b"{}")
        assert exc_info.value.returncode == 3
        assert "fatal: invalid API key" in exc_info.value.stderr_tail
