"""Memory caps, unaffected filesystem access and SLO benchmarks."""

import pytest

from tests.factories import make_coordinator, make_world, start_job
from nfs_copy_validator import BenchmarkConfig, ResourceLimitExceeded, ResourceLimits, run_benchmark
from nfs_copy_validator.model import CopyToken, Lease, ProgressInterval, RangeLock, Waiter
from nfs_copy_validator.resources import ResourceManager


def test_all_control_structures_enforce_hard_caps():
    limits = ResourceLimits(
        max_tokens=1,
        max_progress_intervals=1,
        max_leases=1,
        max_range_locks=1,
        max_waiters=1,
    )
    manager = ResourceManager(limits)

    manager.issue_token(CopyToken("t1", "j", "s", "v", 1, 0.0))
    with pytest.raises(ResourceLimitExceeded):
        manager.issue_token(CopyToken("t2", "j", "s", "v", 1, 0.0))

    manager.record_progress(ProgressInterval("j", 0, 0, 1, "d1", 1, 0.0))
    with pytest.raises(ResourceLimitExceeded):
        manager.record_progress(ProgressInterval("j", 1, 1, 2, "d2", 1, 0.0))

    manager.acquire_lease(Lease("l1", "directory", "/d", "j", "t1", 1, 0.0, 10.0))
    with pytest.raises(ResourceLimitExceeded):
        manager.acquire_lease(Lease("l2", "directory", "/e", "j", "t2", 1, 0.0, 10.0))

    manager.acquire_range_lock(RangeLock("k1", "/f", 0, 10, "j", "t1", 1, 0.0))
    with pytest.raises(ResourceLimitExceeded):
        manager.acquire_range_lock(RangeLock("k2", "/g", 0, 10, "j", "t2", 1, 0.0))

    manager.add_waiter(Waiter("w1", "lock", "k", "j", 0.0, 10.0))
    with pytest.raises(ResourceLimitExceeded):
        manager.add_waiter(Waiter("w2", "lock", "k", "j", 0.0, 10.0))


def test_resource_memory_accounting_is_real_and_released():
    manager = ResourceManager()
    manager.issue_token(CopyToken("token-accounting", "job-accounting", "snap", "tv", 1, 0.0))
    manager.record_progress(ProgressInterval("job-accounting", 0, 0, 4096, "digest", 4096, 0.0))
    manager.acquire_lease(Lease("lease-accounting", "directory", "/mnt", "job-accounting", "token", 1, 0.0, 30.0))
    manager.acquire_range_lock(RangeLock("lock-accounting", "/f", 0, 4096, "job-accounting", "token", 1, 0.0))
    manager.add_waiter(Waiter("waiter-accounting", "lock", "/f", "job-accounting", 0.0, 30.0))

    usage = manager.usage()
    assert usage.memory_bytes > 500
    assert usage.tokens == 1
    assert usage.progress_intervals == 1
    assert usage.leases == 1
    assert usage.range_locks == 1
    assert usage.waiters == 1

    released = manager.release_job("job-accounting")
    assert sum(released.values()) == 5
    assert manager.usage().memory_bytes == 0


def test_control_byte_cap_is_hard_enforced():
    manager = ResourceManager(ResourceLimits(max_control_bytes=1))

    with pytest.raises(ResourceLimitExceeded):
        manager.issue_token(CopyToken("token-too-large", "j", "s", "v", 1, 0.0))


def test_unaffected_file_remains_accessible_during_copy():
    world = make_world(size=64 * 1024, chunk_size=4096)
    coordinator = make_coordinator(world)
    job = start_job(coordinator, world, "job-isolation")

    coordinator.step_job(job.job_id)
    assert world.fs.read_file(world.unrelated_path) == world.unrelated_content
    assert world.fs.files[world.unrelated_path].attrs.mode == 0o600

    result = coordinator.run_job(job.job_id)
    assert result.status.value == "completed"
    assert world.fs.read_file(world.unrelated_path) == world.unrelated_content


def test_benchmark_meets_completion_and_throughput_slos():
    report = run_benchmark(BenchmarkConfig(jobs=40))

    assert report.ok, report.to_dict()
    assert report.resilient.success_rate >= 0.99
    assert report.throughput_ratio >= 0.75
    assert report.resilient.max_source_switches_per_job <= 1
    assert report.resilient.validation_failures == 0
    assert report.resilient.unrelated_accesses == 40
    assert report.resilient.token_reuse_blocked >= 1
    assert all(value == 0 for value in report.resilient.current_registry_entries.values())
