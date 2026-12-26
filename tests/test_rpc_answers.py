"""Answers of a `JsonRpcChannel` that must not be lost, and requests that are cancelled."""

from __future__ import annotations

import asyncio
import contextlib
import functools
import json
import logging
import os
import sys
from collections.abc import AsyncGenerator, Awaitable
from typing import Any, cast

import pytest
from stdiorpc import (
    ChannelClosedError,
    Framing,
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

    def stop_reading(self) -> None:
        if self.read_fd >= 0:
            os.close(self.read_fd)
            self.read_fd = -1

    def stop_writing(self) -> None:
        if self.write_fd >= 0:
            os.close(self.write_fd)
            self.write_fd = -1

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
    peer = Peer(b_r, b_w)
    try:
        async with channel:
            yield channel, peer
    finally:
        peer.stop_reading()
        peer.stop_writing()


async def _bounded[T](awaitable: Awaitable[T]) -> T:
    return await asyncio.wait_for(awaitable, timeout=TIMEOUT)


async def test_no_handler_starts_while_close_waits() -> None:
    started: list[str] = []
    results: list[bytes] = []
    stopping = asyncio.Event()

    async def handler(msg: RpcRequest | RpcNotification) -> bytes:
        started.append(msg.method)
        inner = asyncio.create_task(channel.request("inner"))
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            stopping.set()
            results.append(await inner)  # answers still arrive for a handler that is finishing
            raise
        return b"null"

    async with _open(handler=handler) as (channel, peer):
        peer.write({"id": 1, "method": "first"})
        inner_id = (await peer.read())["id"]
        closing = asyncio.create_task(channel.close(flush_timeout=TIMEOUT))
        await asyncio.wait_for(stopping.wait(), timeout=TIMEOUT)
        peer.write({"id": 2, "method": "late"}, {"method": "late_notification"})
        answer = await peer.read()
        assert (answer["id"], answer["error"]["code"]) == (2, -32800)
        peer.write({"id": inner_id, "result": "done"})
        await _bounded(closing)
        assert started == ["first"]
        assert results == [b'"done"']


@pytest.mark.parametrize("wrong_id", [None, "1", 1.5, True])
@pytest.mark.parametrize("kind", ["result", "error"])
async def test_answer_with_an_unknown_id_is_reported(wrong_id: object, kind: str) -> None:
    skipped: list[tuple[str, bytes]] = []
    answer = {"code": -32700, "message": "Parse error at line 3"} if kind == "error" else "x" * 999

    def on_skipped(reason: str, preview: bytes) -> None:
        skipped.append((reason, preview))

    async with _open(on_skipped=on_skipped) as (channel, peer):
        request = asyncio.create_task(channel.request("m"))
        await peer.read()
        peer.write({"id": wrong_id, kind: answer}, {"id": 1, "result": True})
        assert await _bounded(request) == b"true"
    [(reason, preview)] = skipped
    assert reason == "unknown_id"
    reported_id = None if wrong_id is True else wrong_id
    assert preview.startswith(f'{{"id":{json.dumps(reported_id)},"{kind}":'.encode())
    assert len(preview) <= 256
    if kind == "error":
        assert b"Parse error at line 3" in preview


async def test_answer_with_an_unknown_id_is_logged(caplog: pytest.LogCaptureFixture) -> None:
    async with _open() as (channel, peer):
        request = asyncio.create_task(channel.request("m"))
        await peer.read()
        with pytest.raises(asyncio.CancelledError):
            request.cancel()
            await request
        # A late answer to a cancelled request is nothing to report
        peer.write({"id": 1, "result": 1}, {"id": None, "error": {"code": 1, "message": "broken"}})
        while not caplog.records:
            await asyncio.sleep(0.001)
    [record] = caplog.records
    assert record.levelno == logging.WARNING
    assert "broken" in record.getMessage()


@pytest.mark.parametrize(
    "answer",
    [
        '{"jsonrpc":"2.0","id":1}',
        '{"id":1,"result":{"score":NaN}}',
        '{"id":1,"error":{"code":1,"message":"m","data":Infinity}}',
    ],
)
async def test_invalid_answer_ends_its_request(answer: str) -> None:
    skipped: list[str] = []
    answered: list[RpcError | None] = []

    def on_skipped(reason: str, _preview: bytes) -> None:
        skipped.append(reason)

    async with _open(on_skipped=on_skipped) as (channel, peer):
        request = asyncio.create_task(
            channel.request("m", on_answered=lambda _result, err: answered.append(err))
        )
        await peer.read()
        # No answers: a method, another id
        peer.write('{"id":1,"method":"m","params":NaN}', '{"id":7}', answer)
        with pytest.raises(RpcError, match="Invalid response") as exc_info:
            await _bounded(request)
        assert exc_info.value.code == -32603
        assert answered == [exc_info.value]
    assert skipped == ["invalid_rpc"] * 3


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
            case "no message":
                raise RpcError(7, cast(str, None))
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
        ("no message", 7, "None"),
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


async def test_error_data_that_python_cannot_parse() -> None:
    data = "1" * 5000  # Python refuses to parse integers of this length

    def handle(_msg: RpcRequest | RpcNotification) -> str:
        raise RpcError(7, "with data", data.encode())

    async with _open(handler=handle) as (_, peer):
        peer.write({"id": 1, "method": "m"})
        answer = await asyncio.wait_for(
            asyncio.to_thread(os.read, peer.read_fd, 65536), timeout=TIMEOUT
        )
    assert f'"data":{data}' in answer.decode()


NO_JSON = ["", "ok", '{"a": 1} x', "[NaN]", "{'a': 1}", b'"\xff"']


@pytest.mark.parametrize("use_async", [False, True])
@pytest.mark.parametrize("result", NO_JSON)
async def test_result_that_is_not_json(
    result: bytes | str, use_async: bool, caplog: pytest.LogCaptureFixture
) -> None:
    async def handle_async(_: object) -> bytes | str:
        return result

    async with _open(handler=handle_async if use_async else lambda _: result) as (_, peer):
        peer.write({"id": 1, "method": "m"})
        answer = await peer.read()
    assert answer["id"] == 1
    assert answer["error"]["code"] == -32603
    assert "result must be JSON" in answer["error"]["message"]
    assert "'m'" in caplog.text


@pytest.mark.parametrize("text", NO_JSON)
async def test_only_json_is_sent(text: bytes | str) -> None:
    async with _open() as (channel, peer):
        with pytest.raises(ValueError, match="params must be JSON"):
            await channel.request("m", text, on_answered=lambda *_: None)
        assert not channel._pending_requests
        assert not channel._on_answered
        with pytest.raises(ValueError, match="params must be JSON"):
            channel.notify("m", text)
        with pytest.raises(ValueError, match="result must be JSON"):
            channel.respond(1, text)
        with pytest.raises(ValueError, match="data must be JSON"):
            channel.respond_error(1, -1, "error", text)
        channel.respond(1, ' {"a":\n[1.5e3, "\\ud83d"]}\n')
        assert await peer.read() == {
            "jsonrpc": "2.0",
            "id": 1,
            "result": {"a": [1500, "\ud83d"]},
        }


async def test_serve_finishes_the_open_requests() -> None:
    started = asyncio.Event()
    finish = asyncio.Event()

    async def handle(msg: RpcRequest | RpcNotification) -> str:
        if msg.method == "last":
            started.set()
        await finish.wait()
        return f'"{msg.method}"'

    async with _open(handler=handle) as (channel, peer):
        serving = asyncio.create_task(channel.serve())
        peer.write({"id": 1, "method": "first"}, {"id": 2, "method": "last"})
        peer.stop_writing()
        await _bounded(started.wait())
        await _bounded(channel.wait_closed())
        assert not serving.done()
        finish.set()
        await _bounded(serving)
        await channel.close()
        assert [(await peer.read())["result"] for _ in range(2)] == ["first", "last"]


async def test_serve_waits_until_the_last_answer_is_written(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`close()` gives up after a while if the peer is slow."""
    result = "x" * 500_000  # more than fits into the pipe
    handled = asyncio.Event()

    async def handle(_msg: RpcRequest | RpcNotification) -> str:
        await channel.wait_closed()
        handled.set()
        return json.dumps(result)

    async with _open(handler=handle) as (channel, peer):
        monkeypatch.setattr(channel, "flush", functools.partial(channel.flush, timeout=0.01))
        serving = asyncio.create_task(channel.serve())
        peer.write({"id": 1, "method": "m"})
        peer.stop_writing()
        await _bounded(handled.wait())
        await asyncio.sleep(0.05)
        assert not serving.done()
        assert (await peer.read())["result"] == result
        await _bounded(serving)


async def test_serve_ends_when_nobody_reads_the_answers() -> None:
    async def handle(msg: RpcRequest | RpcNotification) -> None:
        if msg.method == "endless":
            await asyncio.Event().wait()

    async with _open(handler=handle) as (channel, peer):
        peer.stop_reading()
        peer.write({"id": 1, "method": "endless"}, {"id": 2, "method": "m"})
        peer.stop_writing()
        await _bounded(channel.serve())


async def test_request_that_cannot_be_encoded_leaves_nothing_behind() -> None:
    async with _open() as (channel, _):
        for method, params in (("m", '"\udce9"'), ("\udce9", None)):
            with pytest.raises(UnicodeEncodeError):
                await channel.request(method, params, on_answered=lambda *_: None)
        assert not channel._pending_requests
        assert not channel._on_answered


async def test_cancellation_is_visible_in_pull_mode() -> None:
    async with _open() as (channel, peer):
        params = {"requestId": 1}
        peer.write({"id": 1, "method": "m"}, {"method": "$/cancel_request", "params": params})
        request, cancellation = [
            await asyncio.wait_for(anext(channel.incoming()), timeout=TIMEOUT) for _ in range(2)
        ]
        assert isinstance(request, RpcRequest)
        assert isinstance(cancellation, RpcNotification)
        assert cancellation.method == "$/cancel_request"
        assert json.loads(cancellation.params or b"") == params


async def test_cancelled_request_does_not_wait_for_notification_handlers() -> None:
    release = asyncio.Event()
    handling = asyncio.Event()

    async def handler(_msg: RpcRequest | RpcNotification) -> None:
        handling.set()
        await release.wait()

    async with _open(handler=handler) as (channel, peer):
        # Cancelled in the same step in which the answer arrives
        request = asyncio.create_task(channel.request("m", on_answered=lambda *_: request.cancel()))
        await peer.read()
        peer.write({"method": "n"}, {"id": 1, "result": 1})
        await asyncio.wait_for(handling.wait(), timeout=TIMEOUT)
        with pytest.raises(asyncio.CancelledError):
            await _bounded(request)
        assert not release.is_set()
        assert not channel._handled_before
        release.set()


@pytest.mark.parametrize(
    ("cancel_method", "key"),
    [("$/cancelRequest", "id"), ("$/cancel_request", "requestId"), ("cancel", "requestId")],
)
async def test_cancel_params_fit_the_method(cancel_method: str, key: str) -> None:
    async def handler(_msg: RpcRequest | RpcNotification) -> None:
        await asyncio.sleep(60)

    async with _open(handler=handler, cancel_method=cancel_method) as (channel, peer):
        request = asyncio.create_task(channel.request("m"))
        await peer.read()
        request.cancel()
        message = await peer.read()
        assert (message["method"], message["params"]) == (cancel_method, {key: 1})

        peer.write({"id": 5, "method": "m"}, {"method": cancel_method, "params": {key: 5}})
        answer = await peer.read()
        assert (answer["id"], answer["error"]["code"]) == (5, -32800)


@pytest.mark.parametrize("framing", list(Framing))
@pytest.mark.parametrize(
    ("answer", "ended"),
    [
        ({"id": 2, "result": {"id": 1, "method": "GET"}}, 2),
        ({"id": 2, "error": {"code": 1, "message": "m"}}, 2),
        # The id is not in the preview, or it is no answer
        ({"result": {"id": 1}, "id": 2}, None),
        ({"result": [{"id": 1}, '"}, "id": 1, "result": 1, "'], "id": 2}, None),
        ({"id": 2, "method": "m", "params": {"result": 1}}, None),
        ({"id": 2, "params": {"id": 1}, "method": "m"}, None),
    ],
)
async def test_oversized_answer_ends_only_its_own_request(
    framing: Framing, answer: dict[str, Any], ended: int | None
) -> None:
    skipped = asyncio.Event()
    padding = {key: value for key, value in answer.items() if key in ("result", "error", "params")}
    [key] = padding
    text = json.dumps(answer | {key: [padding[key], "x" * 2000]})
    if framing is Framing.CONTENT_LENGTH:
        text = f"Content-Length: {len(text)}\r\n\r\n{text}"
    async with _open(
        max_frame_bytes=1000, framing=framing, on_skipped=lambda *_: skipped.set()
    ) as (channel, peer):
        requests = {i: asyncio.create_task(channel.request("m")) for i in (1, 2)}
        await asyncio.sleep(0)
        peer.write(text)
        await asyncio.wait_for(skipped.wait(), timeout=TIMEOUT)
        await asyncio.sleep(0)
        assert [i for i, request in requests.items() if request.done()] == [ended] * bool(ended)
    for i, result in enumerate(await asyncio.gather(*requests.values(), return_exceptions=True), 1):
        assert isinstance(result, RpcError if i == ended else ChannelClosedError)


async def test_other_output_of_a_peer_is_not_logged(caplog: pytest.LogCaptureFixture) -> None:
    async with _open() as (channel, peer):
        request = asyncio.create_task(channel.request("m"))
        await peer.read()
        log_line = '{"level":"info","id":1,"msg":"starting"}'
        peer.write("Listening on stdio", log_line, {"id": 1, "result": 1})
        assert await _bounded(request) == b"1"
    assert not caplog.records
