"""Directory leases, range locks and waiters remain bounded and ownership-checked."""

import posixpath

import pytest

from tests.factories import make_coordinator, make_world, start_job
from nfs_copy_validator import ChunkFault, ResourceLimitExceeded, ResourceLimits, TimeoutLayer
from nfs_copy_validator.errors import LockConflict, LockOwnershipError
from nfs_copy_validator.model import RangeLock, Waiter
from nfs_copy_validator.resources import ResourceManager


def test_copy_holds_directory_lease_and_full_range_lock_until_terminal():
    world = make_world(size=32 * 1024, chunk_size=4096)
    coordinator = make_coordinator(world)
    job = start_job(coordinator, world, "job-lock-hold")
    coordinator.step_job(job.job_id)

    lease_id = coordinator.lease_ids[job.job_id]
    lock_id = coordinator.lock_ids[job.job_id]
    lease = coordinator.resources.leases.require(lease_id)
    lock = coordinator.resources.range_locks.require(lock_id)

    assert lease.scope == "directory"
    assert lease.path == posixpath.dirname(world.target_path)
    assert lease.job_id == job.job_id
    assert lease.epoch == 1
    assert lock.path == world.target_path
    assert lock.start == 0
    assert lock.end == pinned_size(world)
    assert lock.job_id == job.job_id
    assert len(coordinator.resources.leases) == 1
    assert len(coordinator.resources.range_locks) == 1

    with pytest.raises(LockOwnershipError):
        coordinator.resources.release_lease(lease_id, "other-task")
    with pytest.raises(LockOwnershipError):
        coordinator.resources.release_range_lock(lock_id, "other-task")
    assert lease_id in coordinator.resources.leases
    assert lock_id in coordinator.resources.range_locks

    coordinator.run_job(job.job_id)
    assert len(coordinator.resources.leases) == 0
    assert len(coordinator.resources.range_locks) == 0


def pinned_size(world) -> int:
    return world.sources.snapshot(world.snapshot_id).size


def test_authority_rotation_rebinds_same_lease_and_lock():
    world = make_world(size=32 * 1024, chunk_size=4096)
    coordinator = make_coordinator(world)
    script = (
        ChunkFault(after_chunks=1, layer=TimeoutLayer.SOURCE),
    )
    job = start_job(coordinator, world, "job-lock-rebind", script=script)
    job_id = job.job_id

    coordinator.step_job(job_id)
    coordinator.step_job(job_id)
    coordinator.step_job(job_id)

    assert job.active_attempt.epoch == 2
    lease_id = coordinator.lease_ids[job_id]
    lock_id = coordinator.lock_ids[job_id]
    lease = coordinator.resources.leases.require(lease_id)
    lock = coordinator.resources.range_locks.require(lock_id)

    assert len(coordinator.resources.leases) == 1
    assert len(coordinator.resources.range_locks) == 1
    assert lease.epoch == 2
    assert lock.epoch == 2
    assert lease.token_id == job.active_attempt.token_id
    assert lock.token_id == job.active_attempt.token_id

    coordinator.run_job(job_id)
    assert coordinator.resources.usage().range_locks == 0


def test_range_lock_conflict_is_detected_half_open():
    manager = ResourceManager()
    first = RangeLock("lock-1", "/data/f", 0, 100, "job-a", "tok-a", 1, 0.0)
    manager.acquire_range_lock(first)
    overlapping = RangeLock("lock-2", "/data/f", 50, 150, "job-b", "tok-b", 1, 0.0)
    non_overlapping = RangeLock("lock-3", "/data/f", 100, 200, "job-c", "tok-c", 1, 0.0)

    with pytest.raises(LockConflict):
        manager.acquire_range_lock(overlapping)
    manager.acquire_range_lock(non_overlapping)


def test_locks_on_other_paths_do_not_conflict():
    world = make_world()
    coordinator = make_coordinator(world)
    job = start_job(coordinator, world, "job-lock-paths")
    other_lock = RangeLock(
        "lock-other",
        world.unrelated_path,
        0,
        len(world.unrelated_content),
        job.job_id,
        job.active_attempt.token_id,
        1,
        coordinator.now(),
    )
    coordinator.resources.acquire_range_lock(other_lock)
    assert len(coordinator.resources.range_locks) == 2
    coordinator.run_job(job.job_id)


def test_waiter_registry_has_hard_cap_and_order():
    manager = ResourceManager(ResourceLimits(max_waiters=2))
    manager.add_waiter(Waiter("w1", "range_lock", "lock:/f", "job-b", 0.0, 10.0))
    manager.add_waiter(Waiter("w2", "range_lock", "lock:/f", "job-c", 0.0, 10.0))

    with pytest.raises(ResourceLimitExceeded):
        manager.add_waiter(Waiter("w3", "range_lock", "lock:/f", "job-d", 0.0, 10.0))

    waiting = manager.waiters_for_resource("lock:/f")
    assert [waiter.waiter_id for waiter in waiting] == ["w1", "w2"]
    manager.cancel_waiter("w1", "job-b")
    assert [waiter.waiter_id for waiter in manager.waiters_for_resource("lock:/f")] == ["w2"]

    with pytest.raises(LockOwnershipError):
        manager.cancel_waiter("w2", "job-other")
