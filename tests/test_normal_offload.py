"""Normal server-side offload has one explicit version and exact snapshot state."""

from tests.factories import make_coordinator, make_world, pinned_snapshot, start_job
from nfs_copy_validator import JobStatus, validate_completed_job


def test_healthy_offload_commits_exact_snapshot_once():
    world = make_world(size=64 * 1024, chunk_size=4096)
    coordinator = make_coordinator(world)
    job = start_job(coordinator, world, "job-normal")

    result = coordinator.run_job(job.job_id)
    snapshot = pinned_snapshot(world)
    visible = world.fs.files[world.target_path]

    assert result.status is JobStatus.COMPLETED
    assert result.commit_count == 1
    assert result.path_used.value == "server_side_offload"
    assert result.attempts == 1
    assert job.commit_count == 1
    assert job.event_kinds().count("target_committed") == 1
    assert visible.version_id == "tv-job-normal"
    assert visible.snapshot_id == world.snapshot_id
    assert visible.manifest_hash == snapshot.manifest_hash
    assert visible.read() == snapshot.read_at(0, snapshot.size)
    assert visible.attrs == snapshot.attrs
    assert visible.acl == snapshot.acl
    assert [chunk.index for chunk in visible.chunks] == list(range(len(snapshot.chunks)))

    report = validate_completed_job(job, world.sources, world.fs, coordinator.resources)
    assert report.ok, report.findings
    usage = coordinator.resources.usage()
    assert usage.tokens == 0
    assert usage.progress_intervals == 0
    assert usage.leases == 0
    assert usage.range_locks == 0
    assert usage.waiters == 0
    assert snapshot.pinned_by == set()
    assert job.cleanup_done is True


def test_atomic_publish_replaces_old_version_without_mixing():
    world = make_world(size=32 * 1024, chunk_size=1024)
    coordinator = make_coordinator(world)
    job = start_job(coordinator, world, "job-atomic")
    old_visible = world.fs.files[world.target_path]

    coordinator.step_job(job.job_id)
    coordinator.step_job(job.job_id)
    in_progress = world.fs.files[world.target_path]

    assert in_progress is old_visible
    assert in_progress.version_id == world.old_target_version
    assert b"OLD-TARGET-CONTENT" in in_progress.read()
    assert len(world.fs.get_staging(job.active_attempt.staging_id).chunks) == 2

    coordinator.run_job(job.job_id)
    published = world.fs.files[world.target_path]
    snapshot = pinned_snapshot(world)

    assert published.version_id == "tv-job-atomic"
    assert published.read() == snapshot.read_at(0, snapshot.size)
    assert b"OLD-TARGET-CONTENT" not in published.read()
    assert world.fs.versions[world.old_target_version].read() == old_visible.read()
