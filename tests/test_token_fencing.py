"""Copy tokens are single-task bindings and hard-capped memory."""

import pytest

from tests.factories import make_coordinator, make_world, start_job
from nfs_copy_validator import ResourceLimitExceeded, ResourceLimits
from nfs_copy_validator.errors import AuthorityViolation, TokenReused, UnknownToken
from nfs_copy_validator.model import CopyRequest, CopyToken
from nfs_copy_validator.resources import ResourceManager


def make_token(token_id: str = "tok-a", job_id: str = "job-a", epoch: int = 1) -> CopyToken:
    return CopyToken(
        token_id=token_id,
        job_id=job_id,
        snapshot_id="snap-1",
        target_version_id="tv-1",
        epoch=epoch,
        issued_at=0.0,
    )


def test_active_token_cannot_be_redeemed_by_another_task():
    world = make_world()
    coordinator = make_coordinator(world)
    job = start_job(coordinator, world, "job-token-owner")
    token_id = job.active_attempt.token_id

    with pytest.raises(TokenReused):
        coordinator.admit_token(token_id, "job-token-thief")
    assert coordinator.resources.token_reuse_attempts == 1

    result = coordinator.run_job(job.job_id)
    assert result.status.value == "completed"


def test_start_request_with_reused_token_is_rejected_without_job_creation():
    world = make_world()
    coordinator = make_coordinator(world)
    owner = start_job(coordinator, world, "job-token-owner-2")
    stolen_token = owner.active_attempt.token_id

    rogue = CopyRequest(
        job_id="job-token-rogue",
        snapshot_id=world.snapshot_id,
        source_path=world.source_path,
        target_path="/mnt/dst/rogue.bin",
        token_id=stolen_token,
    )
    with pytest.raises(TokenReused):
        coordinator.start_copy(rogue)
    assert "job-token-rogue" not in coordinator.jobs
    assert "job-token-owner-2" in coordinator.jobs


def test_retired_token_is_unknown_after_job_cleanup():
    world = make_world()
    coordinator = make_coordinator(world)
    job = start_job(coordinator, world, "job-token-retired")
    token_id = job.active_attempt.token_id
    coordinator.run_job(job.job_id)

    with pytest.raises(UnknownToken):
        coordinator.admit_token(token_id, job.job_id)


def test_token_epoch_mismatch_is_authority_violation():
    manager = ResourceManager()
    manager.issue_token(make_token(epoch=1))

    with pytest.raises(AuthorityViolation):
        manager.redeem_token("tok-a", "job-a", epoch=2)


def test_token_registry_enforces_hard_cap():
    manager = ResourceManager(ResourceLimits(max_tokens=1))
    manager.issue_token(make_token("tok-1", "job-a"))

    with pytest.raises(ResourceLimitExceeded):
        manager.issue_token(make_token("tok-2", "job-b"))
