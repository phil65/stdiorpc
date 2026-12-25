"""Tests for Layer 2: JsonRpcChannel (correlation, ordering barrier, cancel, ACP v2 rules)."""

from __future__ import annotations

import asyncio
import json
import os
import sys

import pytest
from stdiorpc import (
    ChannelClosedError,
    Framing,
    JsonRpcChannel,
    ProcessExitError,
    RpcError,
    RpcNotification,
    RpcRequest,
    current_request_id,
)

unix_only = pytest.mark.skipif(sys.platform == "win32", reason="Unix pipe-pair test helper")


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


@unix_only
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


@unix_only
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


@unix_only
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


@unix_only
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


@unix_only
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


@unix_only
async def test_leaving_incoming_keeps_the_messages_not_yet_seen() -> None:
    client, server = _pipe_pair()
    async with client, server:
        requests = [asyncio.create_task(client.request("echo", str(n))) for n in range(3)]
        while server.stats.frames_in < 3:
            await asyncio.sleep(0.01)
        for _ in requests:
            async for msg in server.incoming():
                assert isinstance(msg, RpcRequest)
                server.respond(msg.id, msg.params or b"null")
                break
        results = await asyncio.wait_for(asyncio.gather(*requests), timeout=5.0)
        assert results == [b"0", b"1", b"2"]


@unix_only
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


@unix_only
async def test_null_result_and_null_id_preserved() -> None:
    async def server_handler(msg: RpcRequest | RpcNotification) -> bytes | None:
        if isinstance(msg, RpcRequest) and msg.method == "void":
            return None  # responds with `"result": null`
        return None

    client, server = _pipe_pair(
        right_kwargs={"handler": server_handler, "strict_request_ids": True}
    )
    async with client, server:
        res = await client.request("void")
        assert res == b"null"

    # Also verify `"id": null` with `strict_request_ids=True` returns -32600 (not treated as notif)
    a_r, b_w = os.pipe()
    b_r, a_w = os.pipe()
    try:
        srv = JsonRpcChannel.from_fds(
            b_r, b_w, handler=lambda m: b"null", strict_request_ids=True
        )
        os.close(b_r)
        os.close(b_w)
        b_r = b_w = -1
        async with srv:
            os.write(a_w, b'{"jsonrpc":"2.0","id":null,"method":"ping"}\n')
            await asyncio.sleep(0.05)
            resp = json.loads(os.read(a_r, 4096).decode().strip())
            assert resp["error"]["code"] == -32600
    finally:
        for fd in (a_r, a_w, b_r, b_w):
            if fd >= 0:
                os.close(fd)


@unix_only
async def test_cancel_same_chunk_and_unknown_id_ignored() -> None:
    a_r, b_w = os.pipe()
    b_r, a_w = os.pipe()

    async def handler(msg: RpcRequest | RpcNotification) -> bytes | None:
        if isinstance(msg, RpcRequest):
            if msg.method == "queued":
                await asyncio.sleep(5)
                return b'"done"'
            if msg.method == "later":
                return b'"ok"'
        return None

    try:
        srv = JsonRpcChannel.from_fds(b_r, b_w, handler=handler)
        os.close(b_r)
        os.close(b_w)
        b_r = b_w = -1
        async with srv:
            # Same-chunk request + cancel for id 10, PLUS premature cancel for unknown id 99
            os.write(
                a_w,
                b'{"jsonrpc":"2.0","id":10,"method":"queued"}\n'
                b'{"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":10}}\n'
                b'{"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":99}}\n',
            )
            await asyncio.sleep(0.05)
            # Now send id 99 later — it must NOT be cancelled by the earlier unknown-id cancel
            os.write(a_w, b'{"jsonrpc":"2.0","id":99,"method":"later"}\n')
            await asyncio.sleep(0.05)

            raw = os.read(a_r, 4096).decode().strip().splitlines()
            by_id = {json.loads(line)["id"]: json.loads(line) for line in raw}
            assert by_id[10]["error"]["code"] == -32800
            assert by_id[99]["result"] == "ok"
    finally:
        for fd in (a_r, a_w, b_r, b_w):
            if fd >= 0:
                os.close(fd)


@unix_only
async def test_handler_calling_close_does_not_recurse_or_deadlock() -> None:
    closed_inside = asyncio.Event()

    async def server_handler(msg: RpcRequest | RpcNotification) -> bytes | None:
        if isinstance(msg, RpcRequest) and msg.method == "shutdown":
            await server.close()
            closed_inside.set()
        return None

    client, server = _pipe_pair(right_kwargs={"handler": server_handler})
    async with client, server:
        server_req = asyncio.create_task(client.request("shutdown"))
        await asyncio.wait_for(closed_inside.wait(), timeout=2.0)
        with pytest.raises(ChannelClosedError):
            await server_req


@unix_only
async def test_on_answered_and_filtered_wait_for_notifications() -> None:
    answered_payloads: list[bytes | None] = []
    release_b = asyncio.Event()

    async def client_handler(msg: RpcRequest | RpcNotification) -> None:
        if isinstance(msg, RpcNotification) and msg.method == "slow":
            await release_b.wait()

    async def server_handler(msg: RpcRequest | RpcNotification) -> bytes | None:
        if isinstance(msg, RpcRequest) and msg.method == "go":
            server.notify("fast", b"1")
            server.notify("slow", b"2")
            return b'"yes"'
        return None

    client, server = _pipe_pair(
        left_kwargs={"handler": client_handler},
        right_kwargs={"handler": server_handler},
    )
    async with client, server:
        req = asyncio.create_task(
            client.request("go", on_answered=lambda res, _err: answered_payloads.append(res))
        )
        await asyncio.sleep(0.03)
        # on_answered fired immediately on wire read, while request still waits for "slow"
        assert answered_payloads == [b'"yes"']
        assert not req.done()
        # Filtered wait for "fast" returns immediately without blocking on "slow"
        await asyncio.wait_for(
            client.wait_for_notifications(select=lambda m, _p: m == "fast"), timeout=1.0
        )
        release_b.set()
        assert await req == b'"yes"'


async def test_spawned_jsonrpc_subprocess_roundtrip() -> None:
    """Cross-platform subprocess JSON-RPC round-trip (runs on Linux, macOS, and Windows)."""
    script = (
        "import json, sys\n"
        "for line in sys.stdin:\n"
        "    msg = json.loads(line)\n"
        "    if 'id' in msg:\n"
        "        out = {'jsonrpc': '2.0', 'id': msg['id'], 'result': msg.get('params')}\n"
        "        print(json.dumps(out), flush=True)\n"
    )
    async with JsonRpcChannel.spawn([sys.executable, "-u", "-c", script]) as rpc:
        res = await rpc.request("echo", b'{"platform":"ok","n":7}')
        assert json.loads(res) == {"platform": "ok", "n": 7}
        res_null = await rpc.request("void")
        assert res_null == b"null"



@unix_only
@pytest.mark.parametrize("use_async", [False, True])
async def test_handler_returning_non_bytes_answers_internal_error(use_async: bool) -> None:
    """A bad handler result must answer -32603, not drop the rest of the incoming batch."""

    def result_for(msg: RpcRequest | RpcNotification) -> object:
        if isinstance(msg, RpcRequest) and msg.method == "bad":
            return {"not": "bytes"}
        if isinstance(msg, RpcRequest) and msg.method == "int":
            return 3  # bytes(3) would be three NUL bytes on the wire
        return b'"ok"'

    async def async_handler(msg: RpcRequest | RpcNotification) -> object:
        return result_for(msg)

    handler = async_handler if use_async else result_for
    client, server = _pipe_pair(right_kwargs={"handler": handler})
    async with client, server:
        bad = asyncio.create_task(client.request("bad"))
        bad_int = asyncio.create_task(client.request("int"))
        good = asyncio.create_task(client.request("good"))
        done, _ = await asyncio.wait({bad, bad_int, good}, timeout=2)
        assert done == {bad, bad_int, good}
        assert good.result() == b'"ok"'
        for task in (bad, bad_int):
            exc = task.exception()
            assert isinstance(exc, RpcError)
            assert exc.code == -32603


@unix_only
async def test_requests_arriving_during_close_do_not_start_new_handlers() -> None:
    """Issue #18: requests arriving while close() awaits handler cleanup must be cancelled."""
    log: list[str] = []
    started_first = asyncio.Event()
    cleanup_gate = asyncio.Event()

    async def handler(msg: RpcRequest | RpcNotification) -> bytes | None:
        if isinstance(msg, RpcRequest):
            log.append(f"start:{msg.method}")
            if msg.method == "first":
                started_first.set()
                try:
                    await asyncio.sleep(5)
                except asyncio.CancelledError:
                    log.append("cancelled:first")
                    await cleanup_gate.wait()
                    raise
            log.append(f"finished:{msg.method}")
            return b'"ok"'
        return None

    client, server = _pipe_pair(right_kwargs={"handler": handler})
    try:
        first = asyncio.create_task(client.request("first"))
        await asyncio.wait_for(started_first.wait(), timeout=2.0)

        closing = asyncio.create_task(server.close())
        await asyncio.sleep(0.05)

        late = asyncio.create_task(client.request("write_file"))
        await asyncio.sleep(0.05)
        cleanup_gate.set()
        await closing

        with pytest.raises((RpcError, ChannelClosedError)):
            await asyncio.wait_for(late, timeout=2.0)
        assert "start:write_file" not in log
        assert "finished:write_file" not in log
    finally:
        await client.close()
        await asyncio.gather(first, return_exceptions=True)


@unix_only
async def test_unencodable_handler_result_error_and_request_params() -> None:
    """Issue #22: encoding failures must answer -32603 and must not leak pending requests."""
    bad_name = os.fsdecode(b"caf\xe9.txt")
    bad_data: object = {"a": 1}

    async def handler(msg: RpcRequest | RpcNotification) -> object:
        assert isinstance(msg, RpcRequest)
        if msg.method == "surrogate_result":
            return json.dumps([bad_name], ensure_ascii=False)
        if msg.method == "surrogate_exc":
            raise ValueError(f"bad name {bad_name}")
        if msg.method == "bad_data":
            err: RpcError = RpcError(1, "x")
            err.data = bad_data  # ty: ignore[invalid-assignment]
            raise err
        if msg.method == "huge_code":
            raise RpcError(1 << 80, "huge")
        return b'"ok"'

    client, server = _pipe_pair(right_kwargs={"handler": handler})
    async with client, server:
        for method in ("surrogate_result", "surrogate_exc", "bad_data", "huge_code"):
            with pytest.raises(RpcError) as exc_info:
                await asyncio.wait_for(client.request(method), timeout=2.0)
            assert exc_info.value.code == -32603

        # Unencodable request params must raise without leaving a dangling pending future.
        with pytest.raises(UnicodeEncodeError):
            await client.request("x", f'"{bad_name}"')
        assert not client._pending_requests
        assert await client.request("control") == b'"ok"'


@unix_only
async def test_cancel_pull_mode_late_timeout_and_lsp_format() -> None:
    """Issue #23: pull mode receives cancel, late timeout isn't blocked, LSP uses {'id': ...}."""
    import time

    # 1) Pull mode: $/cancel_request arrives via incoming() instead of being dropped.
    client, server = _pipe_pair()
    async with client, server:
        seen: list[str] = []

        async def consume() -> None:
            async for msg in server.incoming():
                seen.append(msg.method)
                if len(seen) == 2:
                    break

        consumer = asyncio.create_task(consume())
        req = asyncio.create_task(client.request("slow"))
        await asyncio.sleep(0.05)
        req.cancel()
        with pytest.raises(asyncio.CancelledError):
            await req
        await asyncio.wait_for(consumer, timeout=2.0)
        assert seen == ["slow", "$/cancel_request"]

    # 2) Late cancellation: timeout expiring on the same tick as the response isn't held up by
    #    a slow notification handler.
    a_r, b_w = os.pipe()
    b_r, a_w = os.pipe()
    try:
        ch = JsonRpcChannel.from_fds(a_r, a_w, handler=lambda _m: asyncio.sleep(2.0))
        os.close(a_r)
        os.close(a_w)
        a_r = a_w = -1
        async with ch:

            async def call() -> bytes:
                async with asyncio.timeout(0.1):
                    return await ch.request("x")

            start = time.monotonic()
            task = asyncio.create_task(call())
            await asyncio.sleep(0.02)
            os.write(b_w, b'{"jsonrpc":"2.0","method":"n"}\n{"jsonrpc":"2.0","id":1,"result":1}\n')
            time.sleep(0.15)  # loop is busy so response + timeout expire on the same turn
            with pytest.raises(TimeoutError):
                await task
            assert time.monotonic() - start < 1.0
    finally:
        for fd in (a_r, a_w, b_r, b_w):
            if fd >= 0:
                os.close(fd)

    # 3) LSP cancel format: $/cancelRequest uses {"id": ...} in both directions.
    started = asyncio.Event()
    cancelled = asyncio.Event()

    async def lsp_server(msg: RpcRequest | RpcNotification) -> bytes | None:
        if isinstance(msg, RpcRequest) and msg.method == "textDocument/hover":
            started.set()
            try:
                await asyncio.sleep(10)
            except asyncio.CancelledError:
                cancelled.set()
                raise
        return b"null"

    lsp_c, lsp_s = _pipe_pair(
        left_kwargs={"cancel_method": "$/cancelRequest"},
        right_kwargs={"handler": lsp_server, "cancel_method": "$/cancelRequest"},
    )
    async with lsp_c, lsp_s:
        task = asyncio.create_task(lsp_c.request("textDocument/hover"))
        await asyncio.wait_for(started.wait(), timeout=2.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await asyncio.wait_for(cancelled.wait(), timeout=2.0)
