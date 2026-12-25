"""Lots of stderr lines and skipped messages, which the callbacks get one by one."""

from __future__ import annotations

import asyncio
import sys
import time

import pytest
from stdiorpc import JsonRpcChannel, StdioChannel

Channel = type[StdioChannel] | type[JsonRpcChannel]

CHANNELS = [StdioChannel, JsonRpcChannel]


@pytest.mark.parametrize("channel", CHANNELS)
@pytest.mark.parametrize("source", ["stderr", "stdout"])
async def test_other_tasks_run_while_the_peer_writes_without_an_end(
    channel: Channel, source: str
) -> None:
    script = f"import sys\nwhile True: sys.{source}.write('some output\\n' * 100)"
    in_a_row = most_in_a_row = total = 0

    def callback(*_: object) -> None:
        nonlocal in_a_row, most_in_a_row, total
        in_a_row += 1
        total += 1
        most_in_a_row = max(most_in_a_row, in_a_row)

    ch = channel.spawn([sys.executable, "-c", script], on_stderr=callback, on_skipped=callback)
    time.sleep(0.5)  # a program that is busy with something else
    while total < 10_000:
        await asyncio.sleep(0)
        in_a_row = 0
    assert most_in_a_row <= 1000
    await ch.close(graceful_timeout=0.1)


@pytest.mark.parametrize("channel", CHANNELS)
async def test_all_lines_are_reported_before_the_end(channel: Channel) -> None:
    script = "import sys; sys.stderr.write(''.join(f'{i}\\n' for i in range(10_000))); sys.exit(3)"
    lines: list[str] = []
    ch = channel.spawn(
        [sys.executable, "-c", script], on_stderr=lines.append, stderr_tail_lines=2
    )
    assert await ch.wait_closed() == 3
    assert lines == [str(i) for i in range(10_000)]
    assert ch.stderr_tail == ["9998", "9999"]
    await ch.close()


@pytest.mark.parametrize("channel", CHANNELS)
async def test_all_lines_are_reported_before_close_returns(channel: Channel) -> None:
    script = (
        "import sys; sys.stdin.read(); sys.stderr.write(''.join(f'{i}\\n' for i in range(10_000)))"
    )
    lines: list[str] = []
    ch = channel.spawn([sys.executable, "-c", script], on_stderr=lines.append)
    assert await ch.close(graceful_timeout=10) == 0
    assert lines == [str(i) for i in range(10_000)]
