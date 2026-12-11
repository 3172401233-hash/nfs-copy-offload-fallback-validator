"""Authority epochs and private staging prevent concurrent or stale commits."""

import pytest

from tests.factories import make_coordinator, make_world, pinned_snapshot, start_job
from nfs_copy_validator import ChunkFault, TimeoutLayer
from nfs_copy_validator.errors import AuthorityViolation, StagingError


def test_unverified_staging_cannot_publish():
    world = make_world(size=8 * 1024, chunk_size=4096)
    coordinator = make_coordinator(world)
    job = start_job(coordinator, world, "job-unverified")
    staging_id = job.active_attempt.staging_id

    with pytest.raises(StagingError):
        world.fs.publish(
            staging_id,
            published_at=coordinator.now(),
            snapshot=pinned_snapshot(world),
        )

    coordinator.run_job(job.job_id)


def test_stale_epoch_write_to_fenced_staging_is_rejected():
    world = make_world(size=16 * 1024, chunk_size=4096)
    coordinator = make_coordinator(world)
    script = (
        ChunkFault(after_chunks=1, layer=TimeoutLayer.SOURCE, cancel_ack=False),
    )
    job = start_job(coordinator, world, "job-stale-fence", script=script)
    snapshot = pinned_snapshot(world)

    coordinator.run_job(job.job_id)
    old_attempt = job.attempts[0]

    assert old_attempt.state.value == "fenced"
    assert "authority_fenced" in job.event_kinds()
    with pytest.raises(AuthorityViolation):
        world.fs.write_chunk(
            old_attempt.staging_id,
            snapshot.chunk(0),
            epoch=old_attempt.epoch + 1,
        )
    with pytest.raises(StagingError):
        world.fs.write_chunk(old_attempt.staging_id, snapshot.chunk(0))


def test_completed_job_cannot_commit_again():
    world = make_world(size=8 * 1024, chunk_size=4096)
    coordinator = make_coordinator(world)
    job = start_job(coordinator, world, "job-double-commit")
    result = coordinator.run_job(job.job_id)

    assert result.commit_count == 1
    with pytest.raises(StagingError):
        world.fs.publish(
            job.active_attempt.staging_id,
            published_at=coordinator.now(),
            snapshot=pinned_snapshot(world),
        )


def test_duplicate_chunk_delivery_is_idempotent_and_creates_one_block():
    world = make_world(size=8 * 1024, chunk_size=4096)
    coordinator = make_coordinator(world)
    job = start_job(coordinator, world, "job-duplicate-chunk")
    snapshot = pinned_snapshot(world)
    staging_id = job.active_attempt.staging_id

    first_write = world.fs.write_chunk(
        staging_id, snapshot.chunk(0), epoch=job.current_epoch
    )
    duplicate_write = world.fs.write_chunk(
        staging_id, snapshot.chunk(0), epoch=job.current_epoch
    )

    assert first_write is True
    assert duplicate_write is False
    assert len(world.fs.get_staging(staging_id).chunks) == 1

    result = coordinator.run_job(job.job_id)
    assert result.status.value == "completed"
    published = world.fs.files[world.target_path]
    assert [chunk.index for chunk in published.chunks] == list(range(len(snapshot.chunks)))
    assert published.read() == snapshot.read_at(0, snapshot.size)


def test_fallback_uses_new_private_staging_not_old_partial_blocks():
    world = make_world(size=32 * 1024, chunk_size=4096)
    coordinator = make_coordinator(world)
    script = (
        ChunkFault(after_chunks=2, layer=TimeoutLayer.SOURCE),
        ChunkFault(after_chunks=3, layer=TimeoutLayer.SOURCE),
    )
    job = start_job(coordinator, world, "job-fallback-staging", script=script)

    result = coordinator.run_job(job.job_id)
    snapshot = pinned_snapshot(world)

    assert result.status.value == "completed"
    assert result.fallback_used is True
    assert result.path_used.value == "client_read_write"
    assert len(job.attempts) == 3
    assert len({attempt.staging_id for attempt in job.attempts}) == 3
    assert job.attempts[0].state.value == "cancelled"
    assert job.attempts[1].state.value == "cancelled"
    assert job.attempts[2].state.value == "succeeded"
    published = world.fs.files[world.target_path]
    assert published.read() == snapshot.read_at(0, snapshot.size)
    assert all(
        world.fs.get_staging(attempt.staging_id).state.value != "committed"
        for attempt in job.attempts[:-1]
    )
