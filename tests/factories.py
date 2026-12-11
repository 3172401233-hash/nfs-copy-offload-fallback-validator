"""Deterministic builders and helpers for NFS validator tests."""

from __future__ import annotations

from nfs_copy_validator.engine import CopyCoordinator, TransferRates
from nfs_copy_validator.limits import ResourceLimits
from nfs_copy_validator.model import CopyRequest
from nfs_copy_validator.scenarios import build_world, deterministic_content


def make_world(
    *,
    size: int = 32 * 1024,
    chunk_size: int = 4096,
    seed: int = 123,
    **kwargs,
):
    content = deterministic_content(size, seed=seed)
    return build_world(content=content, chunk_size=chunk_size, **kwargs)


def make_coordinator(world, limits: ResourceLimits | None = None, clock=None, rates=None):
    return CopyCoordinator(
        world.sources,
        world.targets,
        limits=limits or ResourceLimits(cancel_grace_seconds=0.0),
        clock=clock,
        rates=rates or TransferRates(),
    )


def make_request(
    world,
    job_id: str = "job-test",
    *,
    target_path: str | None = None,
    expected_base_version: bool = True,
    deadline_seconds: float = 10.0,
    **kwargs,
) -> CopyRequest:
    return CopyRequest(
        job_id=job_id,
        snapshot_id=world.snapshot_id,
        source_path=world.source_path,
        target_path=target_path or world.target_path,
        expected_target_version=(
            world.old_target_version if expected_base_version else None
        ),
        deadline_seconds=deadline_seconds,
        **kwargs,
    )


def start_job(
    coordinator: CopyCoordinator,
    world,
    job_id: str = "job-test",
    script=None,
    *,
    target_path: str | None = None,
    expected_base_version: bool = True,
    **request_kwargs,
):
    request = make_request(
        world,
        job_id=job_id,
        target_path=target_path,
        expected_base_version=expected_base_version,
        **request_kwargs,
    )
    return coordinator.start_copy(request, fault_script=script)


def pinned_snapshot(world):
    return world.sources.snapshot(world.snapshot_id)
