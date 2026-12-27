"""Tests for Layer 2: JsonRpcChannel (correlation, ordering barrier, cancel, ACP v2 rules)."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import sys
from collections.abc import Awaitable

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
async def test_concurrent_notification_handlers_can_issue_requests() -> None:
    """Handlers wait for the notifications before their own, not for each other."""
    both_asked = asyncio.Event()
    finished: list[bytes | None] = []

    async def client_handler(msg: RpcRequest | RpcNotification) -> None:
        if msg.method == "changed":
            await client.request("ping", msg.params)
            finished.append(msg.params)

    async def server_handler(msg: RpcRequest | RpcNotification) -> bytes | None:
        # Answer only once both handlers are waiting, the later one first.
        if msg.params == b"2":
            both_asked.set()
        await both_asked.wait()
        return b'"pong"'

    client, server = _pipe_pair(
        left_kwargs={"handler": client_handler},
        right_kwargs={"handler": server_handler},
    )
    async with client, server:
        server.notify("changed", b"1")
        server.notify("changed", b"2")
        while client.stats.frames_in < 4:  # both notifications, both answers
            await asyncio.sleep(0.01)
        await asyncio.wait_for(client.wait_for_notifications(), timeout=5.0)
        assert finished == [b"1", b"2"]
        assert await asyncio.wait_for(client.request("later"), timeout=5.0) == b'"pong"'


@unix_only
async def test_request_in_a_notification_handler_waits_for_later_notifications() -> None:
    """Those that came before the response, as for a request made elsewhere."""
    log: list[str] = []

    async def client_handler(msg: RpcRequest | RpcNotification) -> None:
        if msg.method == "start":
            await client.request("prompt")
            log.append("answered")
        else:
            for _ in range(5):
                await asyncio.sleep(0)
            log.append("update handled")

    def server_handler(msg: RpcRequest | RpcNotification) -> bytes:
        server.notify("update")
        return b"true"

    client, server = _pipe_pair(
        left_kwargs={"handler": client_handler},
        right_kwargs={"handler": server_handler},
    )
    async with client, server:
        server.notify("start")
        while client.stats.frames_in < 3:  # "start", "update" and the answer
            await asyncio.sleep(0.01)
        await asyncio.wait_for(client.wait_for_notifications(), timeout=5.0)
        assert log == ["update handled", "answered"]


@unix_only
async def test_notification_handlers_do_not_wait_in_a_circle() -> None:
    """Whatever the order of the answers, also with more than two handlers."""
    asked: list[bytes | None] = []
    all_asked = asyncio.Event()
    finished: list[bytes | None] = []

    async def client_handler(msg: RpcRequest | RpcNotification) -> None:
        await client.request("ping", msg.params)
        finished.append(msg.params)

    async def server_handler(msg: RpcRequest | RpcNotification) -> bytes:
        asked.append(msg.params)
        if len(asked) == 3:
            all_asked.set()
        await all_asked.wait()
        return b"true"

    client, server = _pipe_pair(
        left_kwargs={"handler": client_handler},
        right_kwargs={"handler": server_handler},
    )
    async with client, server:
        for params in (b"1", b"2", b"3"):
            server.notify("changed", params)
        while client.stats.frames_in < 6:
            await asyncio.sleep(0.01)
        await asyncio.wait_for(client.wait_for_notifications(), timeout=5.0)
        assert sorted(filter(None, finished)) == [b"1", b"2", b"3"]


@unix_only
async def test_many_notification_handlers_can_issue_requests() -> None:
    """They go on in the order of the answers, without each wait looking at all the others."""
    count = 1000
    finished: list[bytes | None] = []

    async def client_handler(msg: RpcRequest | RpcNotification) -> None:
        await client.request("ping", msg.params)
        finished.append(msg.params)

    client, server = _pipe_pair(
        left_kwargs={"handler": client_handler},
        right_kwargs={"handler": lambda msg: b"true"},
    )
    params = [str(i).encode() for i in range(count)]
    async with client, server:
        for item in params:
            server.notify("changed", item)
        while client.stats.frames_in < 2 * count:  # the notifications and the answers
            await asyncio.sleep(0.01)
        await asyncio.wait_for(client.wait_for_notifications(), timeout=20.0)
        assert finished == params


@unix_only
async def test_task_that_outlives_its_notification_handler_keeps_the_ordering() -> None:
    release_notif = asyncio.Event()
    answered = asyncio.Event()
    tasks: list[asyncio.Task[bytes]] = []

    async def client_handler(msg: RpcRequest | RpcNotification) -> None:
        if msg.method == "start":

            async def later() -> bytes:
                return await client.request("go", on_answered=lambda *_: answered.set())

            tasks.append(asyncio.create_task(later()))
        else:
            await release_notif.wait()

    def server_handler(msg: RpcRequest | RpcNotification) -> bytes:
        server.notify("update")
        return b"true"

    client, server = _pipe_pair(
        left_kwargs={"handler": client_handler},
        right_kwargs={"handler": server_handler},
    )
    async with client, server:
        server.notify("start")
        await asyncio.wait_for(answered.wait(), timeout=5.0)
        for _ in range(5):
            await asyncio.sleep(0)
        assert not tasks[0].done()
        release_notif.set()
        assert await asyncio.wait_for(tasks[0], timeout=5.0) == b"true"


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
async def test_close_before_a_notification_handler_started_leaves_nothing_waiting() -> None:
    closing: list[asyncio.Task[int | None]] = []
    started = False

    def client_handler(msg: RpcRequest | RpcNotification) -> Awaitable[None]:
        async def handle() -> None:
            nonlocal started
            started = True

        # Runs before the task that `handle()` gets, and cancels it.
        closing.append(asyncio.create_task(client.close()))
        return handle()

    a_r, b_w = os.pipe()
    b_r, a_w = os.pipe()
    client = JsonRpcChannel.from_fds(a_r, a_w, handler=client_handler)
    try:
        request = asyncio.create_task(client.request("m"))
        await asyncio.sleep(0)
        os.write(b_w, b'{"method":"n"}\n{"id":1,"result":true}\n')
        assert await asyncio.wait_for(request, timeout=5.0) == b"true"
        await asyncio.wait_for(client.wait_for_notifications(), timeout=5.0)
        await closing[0]
        assert not started
    finally:
        await client.close()
        for fd in (a_r, a_w, b_r, b_w):
            os.close(fd)


NOTIFY_AND_HANG = "print('{\"method\":\"n\"}', flush=True); import time; time.sleep(30)"


async def test_cancelled_close_still_ends_the_child() -> None:
    """Also while the channel waits for its handlers, and inside `async with`."""
    started = asyncio.Event()
    cancelled = asyncio.Event()
    release = asyncio.Event()

    async def handler(msg: RpcRequest | RpcNotification) -> None:
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()
            await release.wait()

    rpc = JsonRpcChannel.spawn([sys.executable, "-c", NOTIFY_AND_HANG], handler=handler)

    async def use() -> None:
        async with rpc:
            await asyncio.Event().wait()

    user = asyncio.create_task(use())
    await asyncio.wait_for(started.wait(), timeout=10.0)
    user.cancel()  # leaves the block, `__aexit__` closes
    await asyncio.wait_for(cancelled.wait(), timeout=5.0)
    user.cancel()  # interrupts `__aexit__`
    with pytest.raises(asyncio.CancelledError):
        await user
    assert rpc.returncode is None

    calls = [asyncio.create_task(rpc.close()) for _ in range(2)]
    release.set()
    codes = await asyncio.wait_for(asyncio.gather(*calls), timeout=10.0)
    assert codes[0] is not None and codes[0] != 0
    assert codes == [rpc.returncode] * 2
    assert await rpc.close() == rpc.returncode


async def test_handler_ignoring_its_cancellation_does_not_hold_up_close() -> None:
    started = asyncio.Event()
    release = asyncio.Event()

    async def handler(msg: RpcRequest | RpcNotification) -> None:
        started.set()
        while not release.is_set():
            with contextlib.suppress(asyncio.CancelledError):
                await release.wait()

    rpc = JsonRpcChannel.spawn([sys.executable, "-c", NOTIFY_AND_HANG], handler=handler)
    await asyncio.wait_for(started.wait(), timeout=10.0)
    closing = asyncio.create_task(rpc.close(flush_timeout=0.05, graceful_timeout=0.05))
    try:
        done, _ = await asyncio.wait({closing}, timeout=10.0)
        assert done
        assert closing.result() is not None
    finally:
        release.set()
        await closing


async def test_handler_may_call_close_while_it_is_being_stopped() -> None:
    """It must neither wait for itself nor be waited for."""
    started = asyncio.Event()
    codes: list[int | None] = []

    async def handler(msg: RpcRequest | RpcNotification) -> None:
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            codes.append(await rpc.close())

    rpc = JsonRpcChannel.spawn([sys.executable, "-c", NOTIFY_AND_HANG], handler=handler)
    await asyncio.wait_for(started.wait(), timeout=10.0)
    code = await asyncio.wait_for(
        rpc.close(flush_timeout=60.0, graceful_timeout=0.05), timeout=10.0
    )
    await rpc.wait_for_notifications()
    assert code is not None
    assert codes == [code]


def test_close_from_another_loop_does_not_wait_for_handlers() -> None:
    """The channel's loop is stopped, a timer or a handler in it would never go on."""
    started = asyncio.Event()

    async def handler(msg: RpcRequest | RpcNotification) -> None:
        started.set()
        await asyncio.Event().wait()

    async def use() -> JsonRpcChannel:
        rpc = JsonRpcChannel.spawn([sys.executable, "-c", NOTIFY_AND_HANG], handler=handler)
        await asyncio.wait_for(started.wait(), timeout=10.0)
        return rpc

    with asyncio.Runner() as runner:
        rpc = runner.run(use())
        with asyncio.Runner() as other:
            closing = asyncio.wait_for(rpc.close(graceful_timeout=0.05), timeout=10.0)
            code = other.run(closing)
        assert code is not None and code != 0
        assert runner.run(rpc.close()) == code
        # The handler was cancelled as soon as its loop ran again.
        runner.run(asyncio.wait_for(rpc.wait_for_notifications(), timeout=5.0))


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
            # Only the data is left out
            assert exc_info.value.code == (1 if method == "bad_data" else -32603)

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


@unix_only
async def test_numeric_and_invalid_request_ids_are_answered() -> None:
    """Issue #11: big ints, floats, and invalid ids must never be silently dropped."""
    a_r, b_w = os.pipe()
    b_r, a_w = os.pipe()
    try:
        # Non-strict mode: big int, fractional, and float ids reach handler; bool id gets -32600.
        srv = JsonRpcChannel.from_fds(b_r, b_w, handler=lambda m: b'"ok"', strict_request_ids=False)
        os.close(b_r)
        os.close(b_w)
        b_r = b_w = -1
        async with srv:
            os.write(
                a_w,
                b'{"jsonrpc":"2.0","id":1.5,"method":"ping"}\n'
                b'{"jsonrpc":"2.0","id":2.0,"method":"ping"}\n'
                b'{"jsonrpc":"2.0","id":9223372036854775808,"method":"ping"}\n'
                b'{"jsonrpc":"2.0","id":true,"method":"ping"}\n',
            )
            await asyncio.sleep(0.08)
            lines = [json.loads(line) for line in os.read(a_r, 8192).decode().strip().splitlines()]
            assert len(lines) == 4
            assert lines[0] == {"jsonrpc": "2.0", "id": 1.5, "result": "ok"}
            assert lines[1] == {"jsonrpc": "2.0", "id": 2.0, "result": "ok"}
            assert lines[2] == {"jsonrpc": "2.0", "id": 9223372036854775808, "result": "ok"}
            assert lines[3]["id"] is None
            assert lines[3]["error"]["code"] == -32600
    finally:
        for fd in (a_r, a_w, b_r, b_w):
            if fd >= 0:
                os.close(fd)

    # Strict mode: arbitrary-size int accepted; floats and bools rejected with -32600.
    a_r, b_w = os.pipe()
    b_r, a_w = os.pipe()
    try:
        srv = JsonRpcChannel.from_fds(b_r, b_w, handler=lambda m: b'"ok"', strict_request_ids=True)
        os.close(b_r)
        os.close(b_w)
        b_r = b_w = -1
        async with srv:
            os.write(
                a_w,
                b'{"jsonrpc":"2.0","id":9223372036854775808,"method":"ping"}\n'
                b'{"jsonrpc":"2.0","id":1.5,"method":"ping"}\n'
                b'{"jsonrpc":"2.0","id":2.0,"method":"ping"}\n',
            )
            await asyncio.sleep(0.08)
            lines = [json.loads(line) for line in os.read(a_r, 8192).decode().strip().splitlines()]
            assert len(lines) == 3
            assert lines[0] == {"jsonrpc": "2.0", "id": 9223372036854775808, "result": "ok"}
            assert lines[1]["error"]["code"] == -32600
            assert lines[2]["error"]["code"] == -32600
    finally:
        for fd in (a_r, a_w, b_r, b_w):
            if fd >= 0:
                os.close(fd)


@unix_only
async def test_response_with_integral_float_id_matches_pending_request() -> None:
    """Issue #11: a response echoing integer id 1 as 1.0 must resolve the pending request."""
    a_r, b_w = os.pipe()
    b_r, a_w = os.pipe()
    try:
        ch = JsonRpcChannel.from_fds(a_r, a_w)
        os.close(a_r)
        os.close(a_w)
        a_r = a_w = -1
        async with ch:
            req = asyncio.create_task(ch.request("m"))
            await asyncio.sleep(0.05)
            os.write(b_w, b'{"jsonrpc":"2.0","id":1.0,"result":true}\n')
            assert await asyncio.wait_for(req, timeout=2.0) == b"true"
    finally:
        for fd in (a_r, a_w, b_r, b_w):
            if fd >= 0:
                os.close(fd)


@unix_only
async def test_request_with_a_fractional_id_can_be_cancelled() -> None:
    a_r, b_w = os.pipe()
    b_r, a_w = os.pipe()

    async def handler(_msg: RpcRequest | RpcNotification) -> bytes:
        await asyncio.sleep(60)
        return b"1"

    async with JsonRpcChannel.from_fds(b_r, b_w, handler=handler):
        os.write(a_w, b'{"id":1.5,"method":"m"}\n')
        os.write(a_w, b'{"method":"$/cancel_request","params":{"requestId":1.5}}\n')
        raw = await asyncio.wait_for(asyncio.to_thread(os.read, a_r, 4096), timeout=5.0)
        answer = json.loads(raw)
        assert (answer["id"], answer["error"]["code"]) == (1.5, -32800)
    for fd in (a_r, a_w, b_r, b_w):
        os.close(fd)


@pytest.mark.parametrize("framing", [Framing.NDJSON, Framing.CONTENT_LENGTH])
async def test_skipped_oversized_or_invalid_utf8_response_fails_pending_request(
    framing: Framing,
) -> None:
    """Issue #5: oversized or invalid-UTF-8 responses must fail the matching request, not hang."""
    if framing == Framing.NDJSON:
        server = (
            "import json, sys\n"
            "for line in sys.stdin:\n"
            "    m = json.loads(line)\n"
            "    if 'id' not in m: continue\n"
            "    if m['method'] == 'big': body = b'\"' + b'x' * 500 + b'\"'\n"
            "    elif m['method'] == 'badutf8': body = b'\"\\xff\"'\n"
            "    else: body = b'\"ok\"'\n"
            "    out = b'{\"jsonrpc\":\"2.0\",\"id\":%d,\"result\":' % m['id'] + body + b'}\\n'\n"
            "    sys.stdout.buffer.write(out); sys.stdout.buffer.flush()\n"
        )
    else:
        server = (
            "import json, sys\n"
            "buf, out = sys.stdin.buffer, sys.stdout.buffer\n"
            "while True:\n"
            "    hdr = b''\n"
            "    while not hdr.endswith(b'\\r\\n\\r\\n'):\n"
            "        c = buf.read(1)\n"
            "        if not c: sys.exit(0)\n"
            "        hdr += c\n"
            "    n = int(hdr.decode().split(':')[1].strip())\n"
            "    m = json.loads(buf.read(n))\n"
            "    if m['method'] == 'big': body = b'\"' + b'x' * 500 + b'\"'\n"
            "    elif m['method'] == 'badutf8': body = b'\"\\xff\"'\n"
            "    else: body = b'\"ok\"'\n"
            "    msg = b'{\"jsonrpc\":\"2.0\",\"id\":%d,\"result\":' % m['id'] + body + b'}'\n"
            "    out.write(f'Content-Length: {len(msg)}\\r\\n\\r\\n'.encode() + msg)\n"
            "    out.flush()\n"
        )

    skipped: list[tuple[str, bytes]] = []
    async with JsonRpcChannel.spawn(
        [sys.executable, "-u", "-c", server],
        framing=framing,
        max_frame_bytes=256,
        on_skipped=lambda r, p: skipped.append((r, p)),
    ) as rpc:
        assert await rpc.request("small") == b'"ok"'
        with pytest.raises(RpcError) as big_err:
            await asyncio.wait_for(rpc.request("big"), timeout=2.0)
        assert "oversized" in big_err.value.message
        assert "256" in big_err.value.message

        with pytest.raises(RpcError) as utf8_err:
            await asyncio.wait_for(rpc.request("badutf8"), timeout=2.0)
        assert "invalid_utf8" in utf8_err.value.message

        # Connection stays healthy after skipped responses.
        assert await rpc.request("small") == b'"ok"'
    assert [r for r, _ in skipped] == ["oversized", "invalid_utf8"]


@unix_only
async def test_unmatched_and_invalid_rpc_responses_are_reported_and_fail_requests() -> None:
    """Issue #21: non-int response ids hit on_skipped('unknown_id'); invalid responses fail req."""
    a_r, b_w = os.pipe()
    b_r, a_w = os.pipe()
    skipped: list[tuple[str, bytes]] = []
    try:
        ch = JsonRpcChannel.from_fds(
            a_r, a_w, on_skipped=lambda reason, preview: skipped.append((reason, preview))
        )
        os.close(a_r)
        os.close(a_w)
        a_r = a_w = -1

        async with ch:
            # 1) Unmatchable responses (id: null error, string id) -> reported as unknown_id
            os.write(
                b_w,
                b'{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"Parse error"}}\n'
                b'{"jsonrpc":"2.0","id":"1","result":1}\n',
            )
            await asyncio.sleep(0.05)
            assert [r for r, _ in skipped] == ["unknown_id", "unknown_id"]

            # 2) Invalid responses with known integer id (missing result / NaN) -> fail request
            req_missing = asyncio.create_task(ch.request("missing"))
            req_nan = asyncio.create_task(ch.request("nan"))
            await asyncio.sleep(0.05)
            os.write(
                b_w,
                b'{"jsonrpc":"2.0","id":1}\n'
                b'{"jsonrpc":"2.0","id":2,"result":NaN}\n',
            )
            with pytest.raises(RpcError) as err1:
                await asyncio.wait_for(req_missing, timeout=2.0)
            assert err1.value.code == -32603
            with pytest.raises(RpcError) as err2:
                await asyncio.wait_for(req_nan, timeout=2.0)
            assert err2.value.code == -32603
            assert [r for r, _ in skipped] == [
                "unknown_id",
                "unknown_id",
                "invalid_rpc",
                "invalid_rpc",
            ]
    finally:
        for fd in (a_r, a_w, b_r, b_w):
            if fd >= 0:
                os.close(fd)


@unix_only
@pytest.mark.parametrize(
    ("script", "kill_on_exit"),
    [
        ("read l; setsid sleep 6 </dev/null & sleep 0.1; exit 3", True),
        ("read l; sleep 6 & exit 3", False),
    ],
)
async def test_pending_request_fails_when_child_exits_with_lingering_stdout(
    script: str, kill_on_exit: bool
) -> None:
    """Issue #6: pending requests fail with ProcessExitError even if a descendant holds stdout."""
    rpc = JsonRpcChannel.spawn(["sh", "-c", script], kill_on_exit=kill_on_exit)
    try:
        req = asyncio.create_task(rpc.request("initialize"))
        assert await rpc.wait(timeout=5.0) == 3
        with pytest.raises(ProcessExitError) as exc_info:
            await asyncio.wait_for(req, timeout=2.0)
        assert exc_info.value.returncode == 3
        assert rpc.closed
        with pytest.raises(ProcessExitError) as exc_info2:
            await asyncio.wait_for(rpc.request("again"), timeout=1.0)
        assert exc_info2.value.returncode == 3
    finally:
        await rpc.close(graceful_timeout=0.1, terminate_timeout=0.2)


@unix_only
async def test_request_fails_when_peer_closes_stdin_but_stays_alive() -> None:
    """Issue #20: a request whose write fails with EPIPE must fail instead of hanging forever."""
    child = (
        "import json, os, sys, time\n"
        "line = sys.stdin.readline()\n"
        "msg = json.loads(line)\n"
        "os.close(0)\n"
        "time.sleep(0.3)\n"
        "print(json.dumps({'jsonrpc': '2.0', 'id': msg['id'], 'result': 'first'}), flush=True)\n"
        "time.sleep(5)\n"
    )
    rpc = JsonRpcChannel.spawn([sys.executable, "-u", "-c", child])
    try:
        # First request IS written and read by the child before it closes stdin.
        first = asyncio.create_task(rpc.request("first"))
        await asyncio.sleep(0.15)
        # Second request hits broken pipe on write; it must fail promptly without failing `first`.
        with pytest.raises(ChannelClosedError):
            await asyncio.wait_for(rpc.request("second"), timeout=2.0)
        assert await asyncio.wait_for(first, timeout=2.0) == b'"first"'
    finally:
        await rpc.close(graceful_timeout=0.1, terminate_timeout=0.5)


@unix_only
async def test_rpc_handler_inherits_context_vars_and_resets_nested_request_id() -> None:
    """Issue #25: handlers see opening ContextVars, but nested channels clear current_request_id."""
    from contextvars import ContextVar

    user_var: ContextVar[str] = ContextVar("rpc_user", default="<default>")
    nested_seen: list[tuple[str, int | str | None]] = []

    async def inner_handler(msg: RpcRequest | RpcNotification) -> bytes:
        nested_seen.append((user_var.get(), current_request_id.get()))
        return b'"inner"'

    async def outer_handler(msg: RpcRequest | RpcNotification) -> bytes:
        assert user_var.get() == "alice"
        assert current_request_id.get() == 1
        # Opening a second channel inside a handler must inherit `user_var` but NOT `request_id`.
        ic, isrv = _pipe_pair(right_kwargs={"handler": inner_handler})
        async with ic, isrv:
            ic.notify("ping")
            await asyncio.sleep(0.05)
            assert await ic.request("check") == b'"inner"'
        return f'"{user_var.get()}"'.encode()

    tok = user_var.set("alice")
    try:
        client, server = _pipe_pair(right_kwargs={"handler": outer_handler})
    finally:
        user_var.reset(tok)

    async with client, server:
        res = await client.request("outer")
        assert res == b'"alice"'
    # Notification on inner channel saw None for current_request_id (not outer's id 1).
    assert nested_seen[0] == ("alice", None)
    assert nested_seen[1] == ("alice", 1)
