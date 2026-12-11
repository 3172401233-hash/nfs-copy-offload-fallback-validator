"""Deterministic NFS copy worlds and the headline interleaved scenario."""

from __future__ import annotations

from dataclasses import dataclass, field

from .destination import TargetCluster, TargetEndpoint, TargetFileSystem, VisibleFile
from .engine import CopyCoordinator
from .errors import TokenReused
from .limits import ResourceLimits
from .model import AclEntry, CopyRequest, FileAttributes
from .snapshot import SourceCluster, SourceServer, build_snapshot
from .transport import ChunkFault, TimeoutLayer
from .validator import ValidationReport, validate_completed_job


@dataclass
class NfsWorld:
    sources: SourceCluster
    targets: TargetCluster
    fs: TargetFileSystem
    snapshot_id: str
    source_path: str
    target_path: str
    unrelated_path: str
    unrelated_content: bytes
    old_target_version: str


@dataclass
class ChaosReport:
    ok: bool
    result: dict[str, object]
    validation: dict[str, object]
    token_reuse_blocked: bool
    unrelated_access_ok: bool
    events: list[dict[str, object]] = field(default_factory=list)

    def to_dict(self) -> dict[str, object]:
        return {
            "ok": self.ok,
            "result": self.result,
            "validation": self.validation,
            "token_reuse_blocked": self.token_reuse_blocked,
            "unrelated_access_ok": self.unrelated_access_ok,
            "events": self.events,
        }


def deterministic_content(size: int, seed: int = 82020) -> bytes:
    return bytes(((index * 37 + seed * 11 + index // 256) % 251) for index in range(size))


def _seed_visible(
    fs: TargetFileSystem,
    *,
    path: str,
    version_id: str,
    snapshot,
    published_at: float = 0.0,
    job_id: str = "seed",
) -> VisibleFile:
    visible = VisibleFile(
        path=path,
        version_id=version_id,
        snapshot_id=snapshot.snapshot_id,
        manifest_hash=snapshot.manifest_hash,
        attrs=snapshot.attrs,
        acl=snapshot.acl,
        chunks=snapshot.chunks,
        content_digest=snapshot.data_fingerprint,
        published_at=published_at,
        job_id=job_id,
        epoch=0,
    )
    fs.put_visible_file(visible)
    return visible


def build_world(
    *,
    content: bytes | None = None,
    snapshot_id: str = "snap-nfs-1",
    source_path: str = "/data/source.bin",
    target_path: str = "/mnt/dst/report.bin",
    chunk_size: int = 8192,
    include_source_replica: bool = True,
    include_target_replica: bool = True,
) -> NfsWorld:
    if content is None:
        content = deterministic_content(96 * 1024)
    attrs = FileAttributes(
        mode=0o640,
        uid=2001,
        gid=3001,
        size=len(content),
        mtime_ns=1_765_500_000_000_000_000,
        ctime_ns=1_765_500_000_000_000_000,
        xattrs={"security.selinux": "nfs-copy-validator", "user.origin": "snapshot"},
    )
    acl = (
        AclEntry("root", ("read", "write", "execute")),
        AclEntry("nfs-client", ("read",)),
        AclEntry("backup-team", ("read", "write"), allow=True),
    )
    snapshot = build_snapshot(
        content,
        snapshot_id=snapshot_id,
        path=source_path,
        chunk_size=chunk_size,
        attrs=attrs,
        acl=acl,
        created_at=1_765_500_000.0,
    )
    source_primary = SourceServer(
        "src-a", "10.0.0.11:2049", generation=7, supports_offload=True
    )
    source_primary.add_snapshot(snapshot)
    source_servers = {"src-a": source_primary}
    if include_source_replica:
        source_replica = SourceServer(
            "src-b", "10.0.0.12:2049", generation=7, supports_offload=True
        )
        source_replica.add_snapshot(snapshot)
        source_servers["src-b"] = source_replica
    sources = SourceCluster(source_servers, "src-a")

    fs = TargetFileSystem()
    old_snapshot = build_snapshot(
        b"OLD-TARGET-CONTENT\n" * 64,
        snapshot_id="snap-old-target",
        path=target_path,
        chunk_size=64,
        attrs=FileAttributes(mode=0o644, uid=1000, gid=1000, size=1856),
        acl=(AclEntry("root", ("read", "write")),),
        created_at=1_765_400_000.0,
    )
    old_version = "tv-old-target"
    _seed_visible(
        fs,
        path=target_path,
        version_id=old_version,
        snapshot=old_snapshot,
        published_at=1_765_400_001.0,
    )

    unrelated_path = "/mnt/dst/unrelated.txt"
    unrelated_content = b"unaffected-filesystem-content\n" * 8
    unrelated_snapshot = build_snapshot(
        unrelated_content,
        snapshot_id="snap-unrelated",
        path=unrelated_path,
        chunk_size=128,
        attrs=FileAttributes(mode=0o600, uid=1000, gid=1000, size=len(unrelated_content)),
        acl=(AclEntry("operator", ("read", "write")),),
    )
    _seed_visible(
        fs,
        path=unrelated_path,
        version_id="tv-unrelated",
        snapshot=unrelated_snapshot,
    )

    target_primary = TargetEndpoint("dst-a", "10.0.0.21:2049", fs, generation=3)
    target_endpoints = {"dst-a": target_primary}
    if include_target_replica:
        target_replica = TargetEndpoint("dst-b", "10.0.0.22:2049", fs, generation=3)
        target_endpoints["dst-b"] = target_replica
    targets = TargetCluster(target_endpoints, "dst-a")

    return NfsWorld(
        sources=sources,
        targets=targets,
        fs=fs,
        snapshot_id=snapshot_id,
        source_path=source_path,
        target_path=target_path,
        unrelated_path=unrelated_path,
        unrelated_content=unrelated_content,
        old_target_version=old_version,
    )


def chaos_fault_script() -> tuple[ChunkFault, ...]:
    return (
        ChunkFault(after_chunks=3, layer=TimeoutLayer.SOURCE, cancel_ack=True),
        ChunkFault(after_chunks=4, layer=TimeoutLayer.TARGET, cancel_ack=True),
    )


def run_chaos_scenario(
    *,
    coordinator: CopyCoordinator | None = None,
    world: NfsWorld | None = None,
) -> ChaosReport:
    world = world or build_world()
    coordinator = coordinator or CopyCoordinator(
        world.sources,
        world.targets,
        limits=ResourceLimits(max_target_switches=0),
    )
    request = CopyRequest(
        job_id="job-chaos-82020",
        snapshot_id=world.snapshot_id,
        source_path=world.source_path,
        target_path=world.target_path,
        expected_target_version=world.old_target_version,
        deadline_seconds=60.0,
    )
    job = coordinator.start_copy(request, fault_script=chaos_fault_script())

    token_reuse_blocked = False
    try:
        coordinator.admit_token(job.active_attempt.token_id, "rogue-task-reusing-token")
    except TokenReused:
        token_reuse_blocked = True

    result = coordinator.run_job(job.job_id)
    report: ValidationReport = validate_completed_job(
        job,
        world.sources,
        world.fs,
        coordinator.resources,
    )
    unrelated_access_ok = world.fs.read_file(world.unrelated_path) == world.unrelated_content
    events = [
        {
            "seq": event.seq,
            "time": event.time,
            "kind": event.kind,
            "message": event.message,
            **event.details,
        }
        for event in job.events
    ]
    ok = (
        result.status.value == "completed"
        and result.commit_count == 1
        and report.ok
        and token_reuse_blocked
        and unrelated_access_ok
        and result.source_switches == 1
        and result.fallback_used
    )
    return ChaosReport(
        ok=ok,
        result=result.to_dict(),
        validation={
            "ok": report.ok,
            "findings": [
                {"code": finding.code, "message": finding.message}
                for finding in report.findings
            ],
            "checks": report.checks,
            "metrics": report.metrics,
        },
        token_reuse_blocked=token_reuse_blocked,
        unrelated_access_ok=unrelated_access_ok,
        events=events,
    )
