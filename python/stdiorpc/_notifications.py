"""Order between notification handlers and those who wait for them."""

from __future__ import annotations

import asyncio
import math
from collections import OrderedDict
from collections.abc import Callable, Sequence
from contextvars import ContextVar
from heapq import heappop, heappush
from typing import Any

# Where a wait stands among those of the handlers: the last notification it waits for, the
# handler's own one, and a serial number.
type _Turn = tuple[int, int, int]


class Notification:
    """A notification whose handler is not done yet."""

    __slots__ = ("changed", "method", "number", "params", "turns")

    def __init__(self, number: int, method: str, params: bytes | None) -> None:
        self.number = number
        self.method = method
        self.params = params
        self.turns: set[_Turn] = set()  # the waits of the handler
        # Resolved when the handler is done, starts to wait or goes on. Only if somebody asks.
        self.changed: asyncio.Future[None] | None = None

    def signal_change(self) -> None:
        if self.changed is not None:
            self.changed.set_result(None)
            self.changed = None


current_notification: ContextVar[Notification | None] = ContextVar(
    "stdiorpc_current_notification", default=None
)


class _Heap[T: int | tuple[Any, ...]]:
    """A heap whose entries can become outdated. They are dropped now and then."""

    def __init__(self, is_outdated: Callable[[T], bool]) -> None:
        self._is_outdated = is_outdated
        self._items: list[T] = []
        self._limit = 64

    def push(self, item: T) -> None:
        if len(self._items) >= self._limit:
            self._items = sorted({i for i in self._items if not self._is_outdated(i)})
            self._limit = max(64, 2 * len(self._items))
        heappush(self._items, item)

    def first(self) -> T | None:
        while self._items:
            if not self._is_outdated(self._items[0]):
                return self._items[0]
            heappop(self._items)
        return None


class NotificationOrder:
    """Lets callers wait for the handlers of the notifications received so far.

    Handlers that would wait for each other take turns: the one whose answer came first goes on,
    the others wait for it. What it leaves out are handlers that wait for it: they wait for at
    least as many notifications, so also for its own one.

    Notifications are numbered and a wait is only a number, so its cost hardly depends on how
    many handlers there are. Only a wait with `select` looks at each notification.
    """

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop
        self.received = 0
        self._pending: OrderedDict[int, Notification] = OrderedDict()
        self._running: _Heap[int] = _Heap(self._is_not_running)  # handlers that don't wait
        self._handler_waits: _Heap[tuple[_Turn, Notification, asyncio.Future[None]]] = _Heap(
            lambda entry: entry[2].done()
        )
        # Waits of handlers for selected notifications: the handler and what it waits for.
        self._selective_waits: dict[_Turn, tuple[Notification, list[Notification]]] = {}
        self._other_waits: _Heap[tuple[int, int, asyncio.Future[None]]] = _Heap(
            lambda entry: entry[2].done()
        )
        self._serial = 0

    def __bool__(self) -> bool:
        return bool(self._pending)

    def add(self, method: str, params: bytes | None) -> Notification:
        self.received += 1
        notification = Notification(self.received, method, params)
        self._pending[notification.number] = notification
        self._running.push(notification.number)
        return notification

    def finish(self, notification: Notification) -> None:
        """The handler is done, however it ended."""
        if self._pending.pop(notification.number, None) is not None:
            notification.signal_change()
            self._go_on()

    async def wait(
        self,
        until: int | None = None,
        select: Callable[[str, bytes | None], bool] | None = None,
    ) -> None:
        """Wait for the handlers of all notifications up to number `until`, or the selected."""
        own = current_notification.get()
        if own is not None and not self._is_pending(own):  # done, or of another channel
            own = None
        selected: list[Notification] | None = None
        if select is not None:
            selected = [
                n for n in self._pending.values() if n is not own and select(n.method, n.params)
            ]
            if not selected:
                return
            if own is None:
                await self._wait_for_each(selected)
                return
            until = max(selected[-1].number, own.number)
        elif until is None:
            until = self.received

        self._serial += 1
        future: asyncio.Future[None] = self._loop.create_future()
        if own is None:
            self._other_waits.push((until, self._serial, future))
            self._go_on()
            await future
            return

        turn = (until, own.number, self._serial)
        own.turns.add(turn)
        if selected is None:
            self._handler_waits.push((turn, own, future))
        else:
            self._selective_waits[turn] = (own, selected)
        own.signal_change()
        self._go_on()
        try:
            if selected is None:
                await future
            else:
                await self._wait_for_each(selected, turn)
        finally:
            if turn in own.turns:  # cancelled, or the selected ones are done
                future.cancel()
                self._selective_waits.pop(turn, None)
                self._end_wait(own, turn)
                self._go_on()

    async def _wait_for_each(
        self, selected: Sequence[Notification], turn: _Turn | None = None
    ) -> None:
        """Leaves out handlers whose turn is after `turn`."""
        for notification in selected:
            while self._is_pending(notification) and not (
                turn is not None and notification.turns and min(notification.turns) > turn
            ):
                if notification.changed is None:
                    notification.changed = self._loop.create_future()
                await asyncio.wait({notification.changed})

    def _is_pending(self, notification: Notification) -> bool:
        return self._pending.get(notification.number) is notification

    def _is_not_running(self, number: int) -> bool:
        notification = self._pending.get(number)
        return notification is None or bool(notification.turns)

    def _end_wait(self, own: Notification, turn: _Turn) -> None:
        own.turns.remove(turn)
        if not own.turns and self._is_pending(own):
            self._running.push(own.number)
        own.signal_change()

    def _go_on(self) -> None:
        """End the waits that have nothing left to wait for."""
        oldest = next(iter(self._pending), math.inf)
        while (other := self._other_waits.first()) is not None and other[0] < oldest:
            other[2].set_result(None)

        # All later waits are also for the handler of the first one, so only that can go on.
        while (first := self._handler_waits.first()) is not None:
            turn, own, future = first
            running = self._running.first()
            if running is not None and running <= turn[0]:
                return
            for other_turn, (handler, _) in self._selective_waits.items():
                if (
                    handler is not own
                    and handler.number <= turn[0]
                    and not self._is_held_up(other_turn)
                ):
                    return
            future.set_result(None)
            self._end_wait(own, turn)

    def _is_held_up(self, turn: _Turn) -> bool:
        """Whether a selective wait depends on a handler that waits for all up to a number."""
        for notification in self._selective_waits[turn][1]:
            if self._is_pending(notification) and notification.turns:
                other = min(notification.turns)
                if other < turn and (other not in self._selective_waits or self._is_held_up(other)):
                    return True
        return False
