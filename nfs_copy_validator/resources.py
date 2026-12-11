"""Bounded token, progress, lease, range-lock and waiter registries."""

from __future__ import annotations

from dataclasses import dataclass

from .errors import (
    LockConflict,
    LockOwnershipError,
    TokenNotActive,
    TokenReused,
    UnknownToken,
)
from .limits import BoundedRegistry, ResourceLimits
from .model import CopyToken, Lease, ProgressInterval, RangeLock, TokenStatus, Waiter


@dataclass
class ResourceUsage:
    tokens: int
    progress_intervals: int
    leases: int
    range_locks: int
    waiters: int
    memory_bytes: int
    peak_memory_bytes: int


class ResourceManager:
    """Owns all per-copy control state and enforces hard memory caps."""

    def __init__(self, limits: ResourceLimits | None = None) -> None:
        self.limits = limits or ResourceLimits()
        byte_cap = self.limits.max_control_bytes
        self.tokens = BoundedRegistry[str, CopyToken](
            "copy_tokens", self.limits.max_tokens, byte_cap
        )
        self.progress = BoundedRegistry[tuple[str, int], ProgressInterval](
            "progress_intervals", self.limits.max_progress_intervals, byte_cap
        )
        self.leases = BoundedRegistry[str, Lease](
            "directory_leases", self.limits.max_leases, byte_cap
        )
        self.range_locks = BoundedRegistry[str, RangeLock](
            "range_locks", self.limits.max_range_locks, byte_cap
        )
        self.waiters = BoundedRegistry[str, Waiter](
            "waiters", self.limits.max_waiters, byte_cap
        )
        self.token_reuse_attempts = 0
        self.lock_conflicts = 0

    def issue_token(self, token: CopyToken) -> CopyToken:
        return self.tokens.put(token.token_id, token)

    def redeem_token(
        self,
        token_id: str,
        job_id: str,
        epoch: int | None = None,
    ) -> CopyToken:
        token = self.tokens.get(token_id)
        if token is None:
            raise UnknownToken(f"copy token {token_id} is unknown or retired")
        if token.job_id != job_id:
            self.token_reuse_attempts += 1
            raise TokenReused(
                f"token {token_id} belongs to job {token.job_id}, not {job_id}"
            )
        if token.status.value != "active":
            raise TokenNotActive(f"token {token_id} status is {token.status.value}")
        if epoch is not None and token.epoch != epoch:
            from .errors import AuthorityViolation

            raise AuthorityViolation(
                f"token {token_id} epoch {token.epoch} does not match {epoch}"
            )
        return token

    def set_token_status(self, token_id: str, status: str) -> None:
        token = self.tokens.require(token_id)
        token.status = status if isinstance(status, TokenStatus) else TokenStatus(status)

    def record_progress(self, interval: ProgressInterval) -> ProgressInterval:
        existing = self.progress.get(interval.key)
        if existing is not None and existing.digest != interval.digest:
            raise ValueError(
                f"progress interval {interval.key} changed digest for same range"
            )
        return self.progress.put(interval.key, interval)

    def progress_for_job(self, job_id: str) -> list[ProgressInterval]:
        return [
            interval
            for interval in self.progress.values()
            if interval.job_id == job_id
        ]

    def acquire_lease(self, lease: Lease) -> Lease:
        return self.leases.put(lease.lease_id, lease)

    def release_lease(self, lease_id: str, job_id: str) -> Lease:
        lease = self.leases.require(lease_id)
        if lease.job_id != job_id:
            raise LockOwnershipError(
                f"lease {lease_id} owned by {lease.job_id}, release requested by {job_id}"
            )
        self.leases.remove(lease_id)
        lease.status = lease.status.RELEASED
        return lease

    def acquire_range_lock(self, lock: RangeLock) -> RangeLock:
        for existing in self.range_locks.values():
            if existing.status.value == "active" and lock.overlaps(existing):
                self.lock_conflicts += 1
                raise LockConflict(
                    f"range lock {lock.lock_id} [{lock.start},{lock.end}) "
                    f"overlaps {existing.lock_id}"
                )
        return self.range_locks.put(lock.lock_id, lock)

    def release_range_lock(self, lock_id: str, job_id: str) -> RangeLock:
        lock = self.range_locks.require(lock_id)
        if lock.job_id != job_id:
            raise LockOwnershipError(
                f"range lock {lock_id} owned by {lock.job_id}, "
                f"release requested by {job_id}"
            )
        self.range_locks.remove(lock_id)
        lock.status = lock.status.RELEASED
        return lock

    def add_waiter(self, waiter: Waiter) -> Waiter:
        return self.waiters.put(waiter.waiter_id, waiter)

    def cancel_waiter(self, waiter_id: str, job_id: str) -> Waiter:
        waiter = self.waiters.require(waiter_id)
        if waiter.job_id != job_id:
            raise LockOwnershipError(
                f"waiter {waiter_id} owned by {waiter.job_id}, not {job_id}"
            )
        waiter.status = waiter.status.CANCELLED
        self.waiters.remove(waiter_id)
        return waiter

    def waiters_for_resource(self, resource_key: str) -> list[Waiter]:
        return [
            waiter
            for waiter in self.waiters.values()
            if waiter.resource_key == resource_key
            and waiter.status.value == "waiting"
        ]

    def rebind_job_authority(self, job_id: str, epoch: int, token_id: str) -> None:
        for lease in self.leases.values():
            if lease.job_id == job_id:
                lease.epoch = epoch
                lease.token_id = token_id
        for lock in self.range_locks.values():
            if lock.job_id == job_id:
                lock.epoch = epoch
                lock.token_id = token_id

    def release_job(self, job_id: str) -> dict[str, int]:
        counts = {
            "tokens": 0,
            "progress_intervals": 0,
            "leases": 0,
            "range_locks": 0,
            "waiters": 0,
        }
        for token_id, token in list(self.tokens.items()):
            if token.job_id == job_id:
                self.tokens.remove(token_id)
                counts["tokens"] += 1
        for key, interval in list(self.progress.items()):
            if interval.job_id == job_id:
                self.progress.remove(key)
                counts["progress_intervals"] += 1
        for lease_id, lease in list(self.leases.items()):
            if lease.job_id == job_id:
                self.leases.remove(lease_id)
                counts["leases"] += 1
        for lock_id, lock in list(self.range_locks.items()):
            if lock.job_id == job_id:
                self.range_locks.remove(lock_id)
                counts["range_locks"] += 1
        for waiter_id, waiter in list(self.waiters.items()):
            if waiter.job_id == job_id:
                self.waiters.remove(waiter_id)
                counts["waiters"] += 1
        return counts

    def usage(self) -> ResourceUsage:
        return ResourceUsage(
            tokens=len(self.tokens),
            progress_intervals=len(self.progress),
            leases=len(self.leases),
            range_locks=len(self.range_locks),
            waiters=len(self.waiters),
            memory_bytes=(
                self.tokens.memory_bytes
                + self.progress.memory_bytes
                + self.leases.memory_bytes
                + self.range_locks.memory_bytes
                + self.waiters.memory_bytes
            ),
            peak_memory_bytes=(
                self.tokens.peak_memory_bytes
                + self.progress.peak_memory_bytes
                + self.leases.peak_memory_bytes
                + self.range_locks.peak_memory_bytes
                + self.waiters.peak_memory_bytes
            ),
        )
