"""Requests whose peer closed its input or has exited."""

from __future__ import annotations

import asyncio
import json
import os
import socket
import sys
import time

import pytest
from stdiorpc import (
    ChannelClosedError,
    JsonRpcChannel,
    ProcessExitError,
    RpcNotification,
    RpcRequest,
)

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="Unix descriptors")

TIMEOUT = 10.0


@pytest.mark.parametrize("use_socket", [False, True])
async def test_request_that_cannot_be_written_fails(use_socket: bool) -> None:
    """A pipe reports the error itself, for a blocking socket another thread writes."""
    a_r, b_w = os.pipe()
    if use_socket:
        ours, peers = socket.socketpair()
        b_r, a_w = peers.detach(), ours.detach()
    else:
        b_r, a_w = os.pipe()
    channel = JsonRpcChannel.from_fds(a_r, a_w)
    os.close(a_r)
    os.close(a_w)
    try:
        async with channel:
            answered: list[str] = []
            sent = asyncio.create_task(channel.request("sent"))
            assert b'"sent"' in await asyncio.to_thread(os.read, b_r, 65536)
            os.close(b_r)
            lost = [
                channel.request("lost", on_answered=lambda *_: answered.append("lost"))
                for _ in range(3)
            ]
            results = await asyncio.wait_for(
                asyncio.gather(*lost, return_exceptions=True), timeout=TIMEOUT
            )
            assert [type(result) for result in results] == [ChannelClosedError] * 3
            assert not channel.closed
            # The peer still answers what it got
            os.write(b_w, b'{"id":1,"result":true}\n')
            assert await asyncio.wait_for(sent, timeout=TIMEOUT) == b"true"
            assert not answered
            assert not channel._on_answered
    finally:
        os.close(b_w)


async def test_request_before_the_one_that_was_cut_off_is_still_answered() -> None:
    a_r, b_w = os.pipe()
    b_r, a_w = os.pipe()
    channel = JsonRpcChannel.from_fds(a_r, a_w)
    os.close(a_r)
    os.close(a_w)

    def read_first() -> None:
        received = b""
        while b'"first"' not in received:
            received += os.read(b_r, 4096)

    try:
        async with channel:
            channel.notify("fill the pipe", json.dumps("x" * 300_000))
            await asyncio.sleep(0.05)
            # Both are in the next batch
            first = asyncio.create_task(channel.request("first"))
            second = asyncio.create_task(channel.request("second", json.dumps("x" * 200_000)))
            await asyncio.sleep(0)
            await asyncio.wait_for(asyncio.to_thread(read_first), timeout=TIMEOUT)
            os.write(b_w, b'{"id":1,"result":true}\n')
            os.close(b_r)
            with pytest.raises(ChannelClosedError, match="Write failed"):
                await asyncio.wait_for(second, timeout=TIMEOUT)
            assert await asyncio.wait_for(first, timeout=TIMEOUT) == b"true"
    finally:
        os.close(b_w)


async def test_answer_of_a_process_that_exited_waits_for_slow_handlers() -> None:
    """The answer is in the pipe, but the queue before it is full."""
    script = """
import sys
sys.stdin.readline()
for _ in range(90):
    print('{"method":"n","params":["%s"]}' % ("x" * 2000))
print('{"id":1,"result":true}', flush=True)
"""

    def handler(_msg: RpcRequest | RpcNotification) -> None:
        time.sleep(0.015)

    async with JsonRpcChannel.spawn(
        [sys.executable, "-c", script], handler=handler, max_incoming_frames=16
    ) as channel:
        assert await asyncio.wait_for(channel.request("m"), timeout=TIMEOUT) == b"true"


async def test_failed_write_waits_for_the_exit_code() -> None:
    """The input of a failing process can be gone before its exit code is known."""
    script = """exec <&-; echo '{"method":"ready"}'; echo 'bad option' >&2; sleep 0.2; exit 2"""
    async with JsonRpcChannel.spawn(["sh", "-c", script]) as channel:
        await asyncio.wait_for(channel.incoming_batch(), timeout=TIMEOUT)
        first = asyncio.create_task(channel.request("written, which fails"))
        while channel.is_writable:
            await asyncio.sleep(0.001)
        second = asyncio.create_task(channel.request("not even written"))
        for request in (first, second):
            with pytest.raises(ProcessExitError) as exc_info:
                await asyncio.wait_for(request, timeout=TIMEOUT)
            assert exc_info.value.returncode == 2
            assert exc_info.value.stderr_tail == ["bad option"]


async def test_failed_write_to_a_running_process_ends_the_request() -> None:
    script = """exec <&-; echo '{"method":"ready"}'; exec sleep 30"""
    async with JsonRpcChannel.spawn(["sh", "-c", script]) as channel:
        await asyncio.wait_for(channel.incoming_batch(), timeout=TIMEOUT)
        for _ in range(2):
            with pytest.raises(ChannelClosedError, match="Write failed"):
                await asyncio.wait_for(channel.request("m"), timeout=TIMEOUT)
        assert not channel.closed


async def test_request_after_a_failed_process_has_its_exit_code() -> None:
    script = "import sys; sys.stdin.readline(); sys.exit(3)"
    async with JsonRpcChannel.spawn([sys.executable, "-c", script]) as channel:
        for _ in range(2):
            with pytest.raises(ProcessExitError) as exc_info:
                await asyncio.wait_for(channel.request("m"), timeout=TIMEOUT)
            assert exc_info.value.returncode == 3
    with pytest.raises(ChannelClosedError, match="Connection is closed"):
        await channel.request("m")
