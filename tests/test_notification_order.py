"""Order between notification handlers that wait for each other."""

from __future__ import annotations

import asyncio
import random
from collections.abc import Awaitable, Callable

import pytest
from stdiorpc._notifications import NotificationOrder, current_notification


class Handlers:
    """Starts handlers like `JsonRpcChannel` does, and notes in which order they finish."""

    def __init__(self) -> None:
        self.order = NotificationOrder(asyncio.get_running_loop())
        self.finished: list[int] = []

    def start(
        self, handler: Callable[[], Awaitable[object]], method: str = "m"
    ) -> asyncio.Task[None]:
        notification = self.order.add(method, None)

        async def run() -> None:
            current_notification.set(notification)
            await handler()

        def done(_: asyncio.Task[None]) -> None:
            self.finished.append(notification.number)
            self.order.finish(notification)

        task = asyncio.create_task(run())
        task.add_done_callback(done)
        return task


async def _settle() -> None:
    for _ in range(10):
        await asyncio.sleep(0)


async def test_handlers_waiting_for_each_other_go_on_in_order() -> None:
    handlers = Handlers()
    for _ in range(5):
        handlers.start(handlers.order.wait)
    await asyncio.wait_for(handlers.order.wait(), timeout=5.0)
    assert handlers.finished == [1, 2, 3, 4, 5]


async def test_first_answer_goes_on_first() -> None:
    """The second one was answered before the third notification came: it can't wait for it."""
    handlers = Handlers()
    release = asyncio.Event()
    handlers.start(lambda: handlers.order.wait(3))
    handlers.start(lambda: handlers.order.wait(2))
    handlers.start(release.wait)
    await _settle()
    assert handlers.finished == [2]
    release.set()
    await _settle()
    assert handlers.finished == [2, 3, 1]


async def test_failed_and_cancelled_handlers_let_the_others_go_on() -> None:
    handlers = Handlers()
    release = asyncio.Event()

    async def fail() -> None:
        await handlers.order.wait()
        await release.wait()
        raise ValueError

    failing = handlers.start(fail)
    waiting = [handlers.start(handlers.order.wait) for _ in range(3)]
    outside = asyncio.create_task(handlers.order.wait())
    await _settle()
    waiting[0].cancel()
    waiting[2].cancel()
    await _settle()
    assert handlers.finished == [2, 4]
    assert not outside.done()

    release.set()
    await asyncio.wait_for(outside, timeout=5.0)
    assert handlers.finished == [2, 4, 1, 3]
    assert isinstance(failing.exception(), ValueError)
    assert not handlers.order


async def test_cancelled_first_wait_passes_the_turn_on() -> None:
    handlers = Handlers()
    release = asyncio.Event()
    first = handlers.start(handlers.order.wait)
    handlers.start(handlers.order.wait)
    handlers.start(release.wait)
    await _settle()
    first.cancel()
    await _settle()
    assert handlers.finished == [1]
    release.set()
    await _settle()
    assert handlers.finished == [1, 3, 2]


async def test_handler_waiting_for_selected_notifications_is_waited_for() -> None:
    """It doesn't wait for the first handler, so that one must not overtake it."""
    handlers = Handlers()
    release = asyncio.Event()
    handlers.start(lambda: handlers.order.wait(2))
    handlers.start(lambda: handlers.order.wait(select=lambda method, _: method == "last"))
    handlers.start(release.wait, "last")
    await _settle()
    assert handlers.finished == []
    release.set()
    await _settle()
    assert handlers.finished == [3, 2, 1]


async def test_selective_waits_of_handlers_do_not_form_a_circle() -> None:
    handlers = Handlers()
    for other in ("b", "a"):
        handlers.start(
            lambda other=other: handlers.order.wait(select=lambda method, _: method == other),
            "a" if other == "b" else "b",
        )
    handlers.start(handlers.order.wait)
    await asyncio.wait_for(handlers.order.wait(), timeout=5.0)
    assert sorted(handlers.finished) == [1, 2, 3]


@pytest.mark.parametrize("seed", range(200))
async def test_random_waits_always_end(seed: int) -> None:
    rng = random.Random(seed)
    handlers = Handlers()

    async def steps() -> None:
        for _ in range(rng.randint(0, 3)):
            await asyncio.sleep(0)

    async def wait() -> None:
        until = handlers.order.received
        await steps()
        if rng.random() < 0.3:
            await handlers.order.wait(select=lambda method, _: method == "a")
        else:
            await handlers.order.wait(until)

    async def handler() -> None:
        for _ in range(rng.randint(0, 3)):
            await steps()
            await asyncio.gather(*(wait() for _ in range(rng.randint(1, 2))))

    tasks = []
    for _ in range(rng.randint(2, 9)):
        tasks.append(handlers.start(handler, rng.choice("ab")))
        await steps()
        if rng.random() < 0.2:
            rng.choice(tasks).cancel()
    await asyncio.wait_for(handlers.order.wait(), timeout=10.0)
    assert sorted(handlers.finished) == list(range(1, len(tasks) + 1))
