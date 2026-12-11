"""Hard-bounded in-memory collections used by every state family.

The byte accounting is an explicit model of record size, not Python RSS.  Each
critical map/queue enforces both a maximum number of records and an approximate
byte budget.  Safety stores fail closed instead of silently growing without a
limit.  Caches may opt into deterministic LRU eviction.
"""

from __future__ import annotations

import sys
from collections import OrderedDict, deque
from typing import Any, Callable, Deque, Dict, Generic, Iterator, Optional, TypeVar

from .errors import CapacityExceeded

K = TypeVar("K")
V = TypeVar("V")


def default_size(key: Any, value: Any) -> int:
    estimated = getattr(value, "estimated_bytes", None)
    if callable(estimated):
        try:
            return max(sys.getsizeof(key) + sys.getsizeof(value), int(estimated()))
        except Exception:
            pass
    return sys.getsizeof(key) + sys.getsizeof(value)


class BoundedMap(Generic[K, V]):
    """Ordered map with hard entry and approximate byte limits."""

    def __init__(
        self,
        max_entries: int,
        name: str,
        max_bytes: Optional[int] = None,
        entry_size: Optional[Callable[[K, V], int]] = None,
        evict_on_full: bool = False,
    ) -> None:
        if not isinstance(max_entries, int) or max_entries <= 0:
            raise ValueError("max_entries must be a positive integer")
        if max_bytes is not None and max_bytes <= 0:
            raise ValueError("max_bytes must be a positive integer")
        self.name = name
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self._entry_size = entry_size or default_size
        self.evict_on_full = evict_on_full
        self._data: "OrderedDict[K, V]" = OrderedDict()
        self._bytes = 0
        self.insert_rejections = 0
        self.evictions = 0

    def _size_of(self, key: K, value: V) -> int:
        try:
            return max(0, int(self._entry_size(key, value)))
        except Exception:
            return max(0, sys.getsizeof(key) + sys.getsizeof(value))

    def __setitem__(self, key: K, value: V) -> None:
        if key in self._data:
            old = self._data[key]
            old_size = self._size_of(key, old)
            new_size = self._size_of(key, value)
            self._data[key] = value
            self._data.move_to_end(key)
            self._bytes += new_size - old_size
            if self.max_bytes is not None and self._bytes > self.max_bytes:
                raise CapacityExceeded(
                    f"{self.name} byte limit exceeded: {self._bytes} > {self.max_bytes}"
                )
            return

        size = self._size_of(key, value)
        if self.max_bytes is not None and self._bytes + size > self.max_bytes:
            if not self.evict_on_full:
                self.insert_rejections += 1
                raise CapacityExceeded(
                    f"{self.name} byte limit reached: "
                    f"{self._bytes} + {size} > {self.max_bytes}"
                )
            while self._data and self._bytes + size > self.max_bytes:
                self._evict_oldest()

        if len(self._data) >= self.max_entries:
            if not self.evict_on_full:
                self.insert_rejections += 1
                raise CapacityExceeded(
                    f"{self.name} entry limit reached: {len(self._data)}/{self.max_entries}"
                )
            while len(self._data) >= self.max_entries:
                self._evict_oldest()

        self._data[key] = value
        self._data.move_to_end(key)
        self._bytes += size

    def __getitem__(self, key: K) -> V:
        value = self._data[key]
        self._data.move_to_end(key)
        return value

    def get(self, key: K, default: Optional[V] = None) -> Optional[V]:
        if key not in self._data:
            return default
        return self[key]

    def __contains__(self, key: object) -> bool:
        return key in self._data

    def __len__(self) -> int:
        return len(self._data)

    def __iter__(self) -> Iterator[K]:
        return iter(self._data)

    def keys(self):
        return self._data.keys()

    def values(self):
        return self._data.values()

    def items(self):
        return self._data.items()

    def pop(self, key: K, default: Any = None) -> V:
        if key not in self._data:
            return default
        value = self._data.pop(key)
        self._bytes -= self._size_of(key, value)
        return value

    def clear(self) -> None:
        self._data.clear()
        self._bytes = 0

    def _evict_oldest(self) -> None:
        key, value = self._data.popitem(last=False)
        self._bytes -= self._size_of(key, value)
        self.evictions += 1

    def memory_bytes(self) -> int:
        return max(0, self._bytes)

    def usage(self) -> Dict[str, Any]:
        return {
            "name": self.name,
            "entries": len(self._data),
            "max_entries": self.max_entries,
            "estimated_bytes": self.memory_bytes(),
            "max_bytes": self.max_bytes,
            "insert_rejections": self.insert_rejections,
            "evictions": self.evictions,
        }


class BoundedQueue(Generic[V]):
    """FIFO queue with entry and approximate byte limits."""

    def __init__(
        self,
        max_entries: int,
        name: str,
        max_bytes: Optional[int] = None,
        item_size: Optional[Callable[[V], int]] = None,
    ) -> None:
        if max_entries <= 0:
            raise ValueError("max_entries must be positive")
        self.name = name
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self._item_size = item_size or (lambda item: default_size(None, item))
        self._items: Deque[V] = deque()
        self._bytes = 0
        self.put_rejections = 0

    def _size(self, item: V) -> int:
        try:
            return max(0, int(self._item_size(item)))
        except Exception:
            return sys.getsizeof(item)

    def put(self, item: V) -> None:
        size = self._size(item)
        if len(self._items) >= self.max_entries:
            self.put_rejections += 1
            raise CapacityExceeded(
                f"{self.name} queue entry limit reached: "
                f"{len(self._items)}/{self.max_entries}"
            )
        if self.max_bytes is not None and self._bytes + size > self.max_bytes:
            self.put_rejections += 1
            raise CapacityExceeded(
                f"{self.name} queue byte limit reached: "
                f"{self._bytes} + {size} > {self.max_bytes}"
            )
        self._items.append(item)
        self._bytes += size

    def popleft(self) -> V:
        item = self._items.popleft()
        self._bytes -= self._size(item)
        return item

    def peek(self) -> Optional[V]:
        return self._items[0] if self._items else None

    def clear(self) -> None:
        self._items.clear()
        self._bytes = 0

    def to_list(self) -> list[V]:
        return list(self._items)

    def __len__(self) -> int:
        return len(self._items)

    def __iter__(self) -> Iterator[V]:
        return iter(self._items)

    def memory_bytes(self) -> int:
        return max(0, self._bytes)

    def usage(self) -> Dict[str, Any]:
        return {
            "name": self.name,
            "entries": len(self._items),
            "max_entries": self.max_entries,
            "estimated_bytes": self.memory_bytes(),
            "max_bytes": self.max_bytes,
            "put_rejections": self.put_rejections,
        }


class MemoryLimits:
    """Hard bounds for endpoint, ejection, health, retry and dedup state."""

    def __init__(
        self,
        endpoint_slots: int = 128,
        endpoint_generations: int = 512,
        ejection_records: int = 512,
        health_statistics: int = 512,
        health_observations: int = 2_048,
        retry_queue_entries: int = 256,
        idempotency_records: int = 20_000,
        journal_entries: int = 2_048,
        execution_records: int = 4_096,
        endpoint_bytes: int = 512_000,
        generation_bytes: int = 1_024_000,
        ejection_bytes: int = 1_024_000,
        health_bytes: int = 1_024_000,
        observation_bytes: int = 1_024_000,
        retry_bytes: int = 512_000,
        idempotency_bytes: int = 16_000_000,
        journal_bytes: int = 1_024_000,
        execution_bytes: int = 2_048_000,
        health_sample_window: int = 20,
    ) -> None:
        values = {
            "endpoint_slots": endpoint_slots,
            "endpoint_generations": endpoint_generations,
            "ejection_records": ejection_records,
            "health_statistics": health_statistics,
            "health_observations": health_observations,
            "retry_queue_entries": retry_queue_entries,
            "idempotency_records": idempotency_records,
            "journal_entries": journal_entries,
            "execution_records": execution_records,
            "endpoint_bytes": endpoint_bytes,
            "generation_bytes": generation_bytes,
            "ejection_bytes": ejection_bytes,
            "health_bytes": health_bytes,
            "observation_bytes": observation_bytes,
            "retry_bytes": retry_bytes,
            "idempotency_bytes": idempotency_bytes,
            "journal_bytes": journal_bytes,
            "execution_bytes": execution_bytes,
            "health_sample_window": health_sample_window,
        }
        for name, value in values.items():
            if not isinstance(value, int) or value <= 0:
                raise ValueError(f"memory limit {name} must be a positive integer")
        for name, value in values.items():
            setattr(self, name, value)

    def as_dict(self) -> Dict[str, int]:
        return {
            name: getattr(self, name)
            for name in (
                "endpoint_slots",
                "endpoint_generations",
                "ejection_records",
                "health_statistics",
                "health_observations",
                "retry_queue_entries",
                "idempotency_records",
                "journal_entries",
                "execution_records",
                "endpoint_bytes",
                "generation_bytes",
                "ejection_bytes",
                "health_bytes",
                "observation_bytes",
                "retry_bytes",
                "idempotency_bytes",
                "journal_bytes",
                "execution_bytes",
                "health_sample_window",
            )
        }
