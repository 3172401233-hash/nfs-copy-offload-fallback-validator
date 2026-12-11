"""Hard resource bounds and a memory-accounted registry."""

from __future__ import annotations

import sys
from dataclasses import dataclass
from typing import Callable, Generic, Iterable, Iterator, TypeVar

from .errors import ResourceLimitExceeded

KeyType = TypeVar("KeyType")
ValueType = TypeVar("ValueType")


@dataclass(frozen=True)
class ResourceLimits:
    """Explicit caps for every control structure named by the acceptance brief."""

    max_jobs: int = 1024
    max_tokens: int = 4096
    max_progress_intervals: int = 200_000
    max_leases: int = 4096
    max_range_locks: int = 65_536
    max_waiters: int = 16_384
    max_control_bytes: int = 64 * 1024 * 1024
    max_events_per_job: int = 10_000
    max_staging_versions: int = 4_096
    lease_ttl_seconds: float = 30.0
    cancel_grace_seconds: float = 1.0
    poll_seconds: float = 0.01
    max_source_switches: int = 1
    max_target_switches: int = 1
    max_offload_retries: int = 1
    min_success_rate: float = 0.99
    min_throughput_ratio: float = 0.75


class BoundedRegistry(Generic[KeyType, ValueType]):
    """Dictionary-backed registry with cardinality and estimated byte caps."""

    def __init__(
        self,
        name: str,
        max_entries: int,
        max_bytes: int | None = None,
        estimate: Callable[[ValueType], int] | None = None,
    ) -> None:
        self.name = name
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self.estimate = estimate
        self._items: dict[KeyType, ValueType] = {}
        self._memory_bytes = 0
        self.peak_entries = 0
        self.peak_memory_bytes = 0

    def _size(self, value: ValueType) -> int:
        if self.estimate is not None:
            return int(self.estimate(value))
        measured = getattr(value, "memory_bytes", None)
        if callable(measured):
            return int(measured())
        if measured is not None:
            return int(measured)
        return sys.getsizeof(value)

    def put(self, key: KeyType, value: ValueType) -> ValueType:
        new_size = self._size(value)
        old_size = self._size(self._items[key]) if key in self._items else 0
        new_total_bytes = self._memory_bytes - old_size + new_size

        if key not in self._items:
            if len(self._items) >= self.max_entries:
                raise ResourceLimitExceeded(
                    self.name,
                    self.max_entries,
                    current=len(self._items),
                    requested=1,
                )
            if self.max_bytes is not None and new_total_bytes > self.max_bytes:
                raise ResourceLimitExceeded(
                    f"{self.name}_bytes",
                    self.max_bytes,
                    current=self._memory_bytes,
                    requested=new_size,
                )
        elif self.max_bytes is not None and new_total_bytes > self.max_bytes:
            raise ResourceLimitExceeded(
                f"{self.name}_bytes",
                self.max_bytes,
                current=self._memory_bytes,
                requested=new_size,
            )

        self._items[key] = value
        self._memory_bytes = new_total_bytes
        self.peak_entries = max(self.peak_entries, len(self._items))
        self.peak_memory_bytes = max(self.peak_memory_bytes, self._memory_bytes)
        return value

    def get(self, key: KeyType, default: ValueType | None = None) -> ValueType | None:
        return self._items.get(key, default)

    def require(self, key: KeyType) -> ValueType:
        try:
            return self._items[key]
        except KeyError as exc:
            raise KeyError(f"{self.name} missing key {key!r}") from exc

    def remove(self, key: KeyType) -> ValueType:
        value = self._items.pop(key)
        self._memory_bytes -= self._size(value)
        return value

    def discard(self, key: KeyType) -> None:
        if key in self._items:
            self.remove(key)

    def clear(self) -> int:
        count = len(self._items)
        self._items.clear()
        self._memory_bytes = 0
        return count

    def keys(self) -> Iterable[KeyType]:
        return self._items.keys()

    def values(self) -> Iterable[ValueType]:
        return self._items.values()

    def items(self) -> Iterable[tuple[KeyType, ValueType]]:
        return self._items.items()

    def __getitem__(self, key: KeyType) -> ValueType:
        return self._items[key]

    def __contains__(self, key: object) -> bool:
        return key in self._items

    def __len__(self) -> int:
        return len(self._items)

    def __iter__(self) -> Iterator[KeyType]:
        return iter(self._items)

    @property
    def memory_bytes(self) -> int:
        return self._memory_bytes
