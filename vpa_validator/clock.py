"""Deterministic virtual clock with a heap of scheduled callbacks."""

from __future__ import annotations

import heapq
from collections.abc import Callable
from typing import Any


class VirtualClock:
    def __init__(self) -> None:
        self.now_ms: int = 0
        self._heap: list[tuple[int, int, Callable[[], None]]] = []
        self._sequence = 0
        self.listeners: list[Callable[[int], None]] = []

    def add_listener(self, listener: Callable[[int], None]) -> None:
        self.listeners.append(listener)

    def schedule(self, delay_ms: int, callback: Callable[[], None]) -> None:
        if delay_ms < 0:
            raise ValueError("delay must be non-negative")
        self.schedule_at(self.now_ms + delay_ms, callback)

    def schedule_at(self, at_ms: int, callback: Callable[[], None]) -> None:
        self._sequence += 1
        heapq.heappush(self._heap, (at_ms, self._sequence, callback))

    def advance(self, target_ms: int) -> None:
        if target_ms < self.now_ms:
            raise ValueError("cannot move virtual clock backwards")
        while self._heap and self._heap[0][0] <= target_ms:
            at_ms, _sequence, callback = heapq.heappop(self._heap)
            self.now_ms = at_ms
            callback()
            for listener in list(self.listeners):
                listener(at_ms)
        self.now_ms = target_ms

    def run_for(self, duration_ms: int) -> None:
        self.advance(self.now_ms + duration_ms)

    def pending_count(self) -> int:
        return len(self._heap)

    def next_at_ms(self) -> int | None:
        return self._heap[0][0] if self._heap else None

    def snapshot(self) -> dict[str, Any]:
        return {"now_ms": self.now_ms, "pending_events": self.pending_count()}
