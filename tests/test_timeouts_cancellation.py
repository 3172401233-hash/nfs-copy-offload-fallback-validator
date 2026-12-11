"""Timeout propagation, cancellation and the single safe fallback."""

from tests.factories import make_coordinator, make_world, pinned_snapshot, start_job
from nfs_copy_validator import ChunkFault, TimeoutLayer
from nfs_copy_validator.limits import ResourceLimits
from nfs_copy_validator.model import JobStatus


def test_source_timeout_cancels_remote_and_retries_on_same_snapshot():
    world = make_world(size=32 * 1024, chunk_size=4096)
    coordinator = make_coordinator(world)
    script = (
        ChunkFault(after_chunks=2, layer=TimeoutLayer.SOURCE, cancel_ack=True),
    )
    job = start_job(coordinator, world, "job-source-timeout", script=script)

    result = coordinator.run_job(job.job_id)
    snapshot = pinned_snapshot(world)

    assert result.status is JobStatus.COMPLETED
    assert result.path_used.value == "server_side_offload"
    assert result.source_switches == 1
    assert result.attempts == 2
    assert job.attempts[0].state.value == "cancelled"
    assert job.attempts[1].state.value == "succeeded"
    assert job.attempts[1].source_server_id == "src-b"
    assert world.sources.servers["src-b"].snapshots[world.snapshot_id].manifest_hash == job.manifest_hash
    assert world.fs.files[world.target_path].read() == snapshot.read_at(0, snapshot.size)
    kinds = job.event_kinds()
    assert "timeout" in kinds
    assert any(
        event.kind == "timeout" and event.details["layer"] == "source_server"
        for event in job.events
    )
    assert any(
        event.kind == "remote_cancel_requested"
        and event.details["attempt"] == job.attempts[0].attempt_id
        for event in job.events
    )
    assert any(
        event.kind == "cancel_acknowledged"
        and event.details["attempt"] == job.attempts[0].attempt_id
        for event in job.events
    )
    assert "source_switch_retry" in kinds


def test_target_timeout_switches_to_alternate_target():
    world = make_world(size=32 * 1024, chunk_size=4096)
    coordinator = make_coordinator(world)
    script = (
        ChunkFault(after_chunks=2, layer=TimeoutLayer.TARGET, cancel_ack=True),
    )
    job = start_job(coordinator, world, "job-target-timeout", script=script)

    result = coordinator.run_job(job.job_id)

    assert result.status is JobStatus.COMPLETED
    assert result.target_switches == 1
    assert job.attempts[-1].target_endpoint_id == "dst-b"
    assert job.attempts[-1].state.value == "succeeded"
    assert world.fs.files[world.target_path].version_id == "tv-job-target-timeout"
    assert world.fs.files[world.target_path].acl == pinned_snapshot(world).acl


def test_explicit_cancel_stops_remote_and_releases_everything():
    world = make_world(size=32 * 1024, chunk_size=4096)
    coordinator = make_coordinator(
        world,
        ResourceLimits(cancel_grace_seconds=0.0),
    )
    job = start_job(coordinator, world, "job-explicit-cancel")
    coordinator.step_job(job.job_id)
    coordinator.step_job(job.job_id)

    assert coordinator.request_cancel(job.job_id, reason="operator abort") is True
    result = coordinator.run_job(job.job_id)

    assert result.status is JobStatus.CANCELLED
    assert result.commit_count == 0
    assert job.commit_count == 0
    assert job.attempts[0].state.value == "fenced"
    assert job.has_event("remote_cancel_requested")
    assert job.has_event("authority_fenced")
    assert job.has_event("job_cancelled")
    assert world.fs.files[world.target_path].version_id == world.old_target_version
    assert world.fs.files[world.target_path].read().startswith(b"OLD-TARGET-CONTENT")
    usage = coordinator.resources.usage()
    assert (usage.tokens, usage.progress_intervals, usage.leases, usage.range_locks, usage.waiters) == (0, 0, 0, 0, 0)
    assert pinned_snapshot(world).pinned_by == set()
    assert job.cleanup_done is True


def test_cancel_acknowledgement_terminates_remote_without_fence():
    world = make_world(size=16 * 1024, chunk_size=4096)
    coordinator = make_coordinator(world)
    job = start_job(coordinator, world, "job-cancel-ack")
    coordinator.step_job(job.job_id)
    coordinator.request_cancel(job.job_id, reason="client cancel")
    handle = coordinator.handles[job.active_attempt_id]
    handle.acknowledge_cancel()

    result = coordinator.run_job(job.job_id)

    assert result.status is JobStatus.CANCELLED
    assert job.attempts[0].state.value == "cancelled"
    assert not job.has_event("authority_fenced")
    assert job.has_event("cancel_acknowledged")
    assert coordinator.resources.usage().leases == 0


def test_client_timeout_starts_one_client_fallback_after_authority_retired():
    world = make_world(size=32 * 1024, chunk_size=4096)
    coordinator = make_coordinator(world)
    job = start_job(coordinator, world, "job-client-timeout")
    coordinator.note_client_timeout(job.job_id)

    result = coordinator.run_job(job.job_id)
    snapshot = pinned_snapshot(world)

    assert result.status is JobStatus.COMPLETED
    assert result.fallback_used is True
    assert result.path_used.value == "client_read_write"
    assert result.attempts == 2
    assert job.events_of("timeout")[0].details["layer"] == "client"
    assert job.has_event("remote_cancel_requested")
    assert job.has_event("client_fallback_started")
    assert world.fs.files[world.target_path].read() == snapshot.read_at(0, snapshot.size)


def test_second_source_failure_after_one_switch_uses_client_fallback():
    world = make_world(size=32 * 1024, chunk_size=4096)
    coordinator = make_coordinator(world)
    script = (
        ChunkFault(after_chunks=1, layer=TimeoutLayer.SOURCE),
        ChunkFault(after_chunks=2, layer=TimeoutLayer.SOURCE),
    )
    job = start_job(coordinator, world, "job-source-budget", script=script)

    result = coordinator.run_job(job.job_id)

    assert result.status is JobStatus.COMPLETED
    assert result.source_switches == 1
    assert result.fallback_used is True
    assert len(job.attempts) == 3
    assert job.source_switch_count <= coordinator.limits.max_source_switches
