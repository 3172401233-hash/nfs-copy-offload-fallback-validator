"""Source/target switching preserves one pinned snapshot and explicit retry bound."""

import pytest

from tests.factories import make_coordinator, make_world, pinned_snapshot, start_job
from nfs_copy_validator import ChunkFault, TimeoutLayer
from nfs_copy_validator.errors import SnapshotMismatch
from nfs_copy_validator.snapshot import SourceCluster, build_snapshot
from nfs_copy_validator.snapshot import SourceServer


def test_replica_contains_byte_identical_manifest():
    world = make_world()
    primary = world.sources.servers["src-a"].snapshots[world.snapshot_id]
    replica = world.sources.servers["src-b"].snapshots[world.snapshot_id]

    assert replica.manifest_hash == primary.manifest_hash
    assert replica.data_fingerprint == primary.data_fingerprint
    assert replica.metadata_fingerprint == primary.metadata_fingerprint


def test_mismatched_alternate_source_is_rejected():
    primary_snapshot = build_snapshot(b"primary-source-content", snapshot_id="s", chunk_size=4)
    replica_snapshot = build_snapshot(b"different-replica-content", snapshot_id="s", chunk_size=4)
    cluster = SourceCluster(
        {
            "src-a": SourceServer("src-a", "1", snapshots={"s": primary_snapshot}),
            "src-b": SourceServer("src-b", "2", snapshots={"s": replica_snapshot}),
        },
        "src-a",
    )

    with pytest.raises(SnapshotMismatch):
        cluster.select_source_after_failure(
            "src-a", "s", switch_count=0, max_switches=1
        )


def test_source_switch_budget_is_exhausted_after_one_retry():
    cluster = SourceCluster(
        {
            "src-a": SourceServer("src-a", "1", healthy=False),
            "src-b": SourceServer("src-b", "2", healthy=True),
        },
        "src-a",
    )
    with pytest.raises(SnapshotMismatch):
        cluster.select_source_after_failure(
            "src-a", "missing", switch_count=1, max_switches=1
        )


def test_switched_copy_preserves_xattrs_and_acl():
    world = make_world(size=32 * 1024, chunk_size=4096)
    coordinator = make_coordinator(world)
    script = (
        ChunkFault(after_chunks=2, layer=TimeoutLayer.SOURCE),
    )
    job = start_job(coordinator, world, "job-switch-metadata", script=script)
    result = coordinator.run_job(job.job_id)
    snapshot = pinned_snapshot(world)
    published = world.fs.files[world.target_path]

    assert result.source_switches == 1
    assert published.attrs == snapshot.attrs
    assert published.attrs.xattrs["user.origin"] == "snapshot"
    assert published.acl == snapshot.acl
    assert published.read() == snapshot.read_at(0, snapshot.size)
