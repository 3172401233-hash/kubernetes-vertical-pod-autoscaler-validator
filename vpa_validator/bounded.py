"""Hard-capped in-memory collections and conservative byte accounting."""

from __future__ import annotations

import sys
from collections import OrderedDict, deque
from collections.abc import Callable
from dataclasses import dataclass, fields, is_dataclass
from typing import Any, Generic, TypeVar

T = TypeVar("T")


class MemoryLimitError(RuntimeError):
    """Raised when a bounded collection exceeds its explicit entry/byte cap."""


def estimate_size(value: Any, seen: set[int] | None = None) -> int:
    """Conservative recursive size estimate used for memory budgets."""
    if seen is None:
        seen = set()
    value_id = id(value)
    if value_id in seen:
        return 0
    seen.add(value_id)

    if value is None or isinstance(value, (bool, int, float)):
        return sys.getsizeof(value)
    if isinstance(value, (str, bytes, bytearray)):
        return sys.getsizeof(value)
    if is_dataclass(value) and not isinstance(value, type):
        total = sys.getsizeof(value)
        for field in fields(value):
            total += estimate_size(getattr(value, field.name), seen)
        return total
    if isinstance(value, dict):
        total = sys.getsizeof(value)
        for key, item in value.items():
            total += estimate_size(key, seen) + estimate_size(item, seen)
        return total
    if isinstance(value, (list, tuple, set, frozenset, deque)):
        total = sys.getsizeof(value)
        for item in value:
            total += estimate_size(item, seen)
        return total
    return sys.getsizeof(value)


@dataclass
class MemoryPeak:
    entries: int = 0
    bytes: int = 0


class BoundedDict(Generic[T]):
    """Mapping with both an entry cap and an accounted byte cap."""

    def __init__(self, name: str, max_entries: int, max_bytes: int) -> None:
        self.name = name
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self._data: dict[str, T] = {}
        self.peak = MemoryPeak()
        self.rejections = 0
        self.evictions = 0
        self._update_peak()

    def __contains__(self, key: object) -> bool:
        return key in self._data

    def __getitem__(self, key: str) -> T:
        return self._data[key]

    def __setitem__(self, key: str, value: T) -> None:
        existed = key in self._data
        if not existed and len(self._data) >= self.max_entries:
            self.rejections += 1
            raise MemoryLimitError(f"{self.name}: entry limit {self.max_entries} reached")
        previous = self._data.get(key)
        self._data[key] = value
        size = self.memory_bytes()
        if size > self.max_bytes:
            if existed:
                self._data[key] = previous  # type: ignore[assignment]
            else:
                del self._data[key]
            self.rejections += 1
            raise MemoryLimitError(
                f"{self.name}: byte limit {self.max_bytes} exceeded ({size} bytes)"
            )
        self._update_peak()

    def __delitem__(self, key: str) -> None:
        del self._data[key]
        self._update_peak()

    def __len__(self) -> int:
        return len(self._data)

    def __iter__(self):
        return iter(self._data)

    def get(self, key: str, default: T | None = None) -> T | None:
        return self._data.get(key, default)

    def keys(self):
        return self._data.keys()

    def values(self):
        return self._data.values()

    def items(self):
        return self._data.items()

    def pop(self, key: str) -> T:
        value = self._data.pop(key)
        self._update_peak()
        return value

    def memory_bytes(self) -> int:
        return estimate_size(self._data)

    def _update_peak(self) -> None:
        self.peak.entries = max(self.peak.entries, len(self._data))
        self.peak.bytes = max(self.peak.bytes, self.memory_bytes())

    def budget(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "entries": len(self._data),
            "peak_entries": self.peak.entries,
            "max_entries": self.max_entries,
            "used_bytes": self.memory_bytes(),
            "peak_bytes": self.peak.bytes,
            "max_bytes": self.max_bytes,
            "rejections": self.rejections,
            "evictions": self.evictions,
            "within_budget": len(self._data) <= self.max_entries and self.memory_bytes() <= self.max_bytes,
        }


class BoundedHistory(Generic[T]):
    """Global ring with per-key rings and hard entry/byte budgets."""

    def __init__(self, name: str, max_entries: int, max_bytes: int, max_per_key: int = 240) -> None:
        self.name = name
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self.max_per_key = max_per_key
        self._rings: OrderedDict[str, deque[T]] = OrderedDict()
        self.peak_entries = 0
        self.peak_bytes = 0
        self.evictions = 0
        self._accounted_bytes = 0

    def add(self, key: str, item: T, sequence: int) -> None:
        ring = self._rings.get(key)
        if ring is None:
            ring = deque()
            self._rings[key] = ring
        self._rings.move_to_end(key)
        ring.append(item)
        self._accounted_bytes += estimate_size(item)
        if len(ring) > self.max_per_key:
            evicted = ring.popleft()
            self._accounted_bytes -= estimate_size(evicted)
            self.evictions += 1

        while self.total_entries() > self.max_entries:
            self._evict_oldest(sequence)
        while self.memory_bytes() > self.max_bytes and self.total_entries() > 0:
            self._evict_oldest(sequence)

        self.peak_entries = max(self.peak_entries, self.total_entries())
        self.peak_bytes = max(self.peak_bytes, self.memory_bytes())

    def _evict_oldest(self, _sequence: int) -> None:
        if not self._rings:
            return
        oldest_key = min(self._rings, key=lambda key: self._rings[key][0].sequence)  # type: ignore[attr-defined]
        ring = self._rings[oldest_key]
        evicted = ring.popleft()
        self._accounted_bytes -= estimate_size(evicted)
        self.evictions += 1
        if not ring:
            del self._rings[oldest_key]

    def get(self, key: str) -> list[T]:
        return list(self._rings.get(key, ()))

    def keys(self) -> list[str]:
        return list(self._rings.keys())

    def total_entries(self) -> int:
        return sum(len(ring) for ring in self._rings.values())

    def memory_bytes(self) -> int:
        return max(0, self._accounted_bytes)

    def budget(self) -> dict[str, Any]:
        used = self.memory_bytes()
        return {
            "name": self.name,
            "entries": self.total_entries(),
            "peak_entries": self.peak_entries,
            "max_entries": self.max_entries,
            "used_bytes": used,
            "peak_bytes": self.peak_bytes,
            "max_bytes": self.max_bytes,
            "evictions": self.evictions,
            "within_budget": self.total_entries() <= self.max_entries and used <= self.max_bytes,
        }


class BoundedOrderedQueue(Generic[T]):
    """Coalescing priority queue with deterministic eviction and byte cap."""

    def __init__(self, name: str, max_entries: int, max_bytes: int) -> None:
        self.name = name
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self._items: OrderedDict[str, T] = OrderedDict()
        self.peak_entries = 0
        self.peak_bytes = 0
        self.evictions = 0
        self.rejections = 0

    def __len__(self) -> int:
        return len(self._items)

    def __contains__(self, key: object) -> bool:
        return key in self._items

    def get(self, key: str) -> T | None:
        return self._items.get(key)

    def push(self, key: str, item: T, priority: Callable[[T], tuple[Any, ...]]) -> None:
        if key in self._items:
            self._items[key] = item
            self._items.move_to_end(key)
        else:
            if len(self._items) >= self.max_entries:
                self._evict_lowest_priority(priority)
            self._items[key] = item
            if self.memory_bytes() > self.max_bytes:
                del self._items[key]
                self.rejections += 1
                raise MemoryLimitError(f"{self.name}: byte limit reached while queueing {key}")
        self.peak_entries = max(self.peak_entries, len(self._items))
        self.peak_bytes = max(self.peak_bytes, self.memory_bytes())

    def pop_next(self, priority: Callable[[T], tuple[Any, ...]]) -> tuple[str, T] | None:
        if not self._items:
            return None
        key = min(self._items, key=lambda candidate: priority(self._items[candidate]))
        return key, self._items.pop(key)

    def remove(self, key: str) -> T | None:
        return self._items.pop(key, None)

    def values(self) -> list[T]:
        return list(self._items.values())

    def memory_bytes(self) -> int:
        return estimate_size(self._items)

    def _evict_lowest_priority(self, priority: Callable[[T], tuple[Any, ...]]) -> None:
        if not self._items:
            return
        key = max(self._items, key=lambda candidate: priority(self._items[candidate]))
        del self._items[key]
        self.evictions += 1

    def budget(self) -> dict[str, Any]:
        used = self.memory_bytes()
        return {
            "name": self.name,
            "entries": len(self._items),
            "peak_entries": self.peak_entries,
            "max_entries": self.max_entries,
            "used_bytes": used,
            "peak_bytes": self.peak_bytes,
            "max_bytes": self.max_bytes,
            "evictions": self.evictions,
            "rejections": self.rejections,
            "within_budget": len(self._items) <= self.max_entries and used <= self.max_bytes,
        }
