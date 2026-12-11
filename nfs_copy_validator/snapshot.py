"""Immutable source snapshots and source-server failover topology."""

from __future__ import annotations

from dataclasses import dataclass, field

from .errors import SnapshotMismatch
from .model import FileAttributes, SourceSnapshot, AclEntry, make_chunk


def build_snapshot(
    content: bytes,
    snapshot_id: str = "snap-1",
    path: str = "/data/source.bin",
    *,
    chunk_size: int = 4096,
    attrs: FileAttributes | None = None,
    acl: tuple[AclEntry, ...] = (
        AclEntry("root", ("read", "write", "execute")),
        AclEntry("nfs-client", ("read",)),
    ),
    created_at: float = 0.0,
) -> SourceSnapshot:
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")
    chunks = tuple(
        make_chunk(index, offset, content[offset : offset + chunk_size])
        for index, offset in enumerate(range(0, len(content), chunk_size))
    )
    file_attrs = attrs or FileAttributes(size=len(content))
    if file_attrs.size != len(content):
        file_attrs = FileAttributes(
            mode=file_attrs.mode,
            uid=file_attrs.uid,
            gid=file_attrs.gid,
            size=len(content),
            mtime_ns=file_attrs.mtime_ns,
            ctime_ns=file_attrs.ctime_ns,
            xattrs=dict(file_attrs.xattrs),
        )
    return SourceSnapshot(
        snapshot_id=snapshot_id,
        path=path,
        attrs=file_attrs,
        acl=tuple(acl),
        chunks=chunks,
        created_at=created_at,
    )


@dataclass
class SourceServer:
    server_id: str
    address: str
    generation: int = 1
    healthy: bool = True
    supports_offload: bool = True
    snapshots: dict[str, SourceSnapshot] = field(default_factory=dict)

    def add_snapshot(self, snapshot: SourceSnapshot) -> None:
        self.snapshots[snapshot.snapshot_id] = snapshot

    def get_snapshot(self, snapshot_id: str) -> SourceSnapshot:
        return self.snapshots[snapshot_id]

    def mark_unhealthy(self) -> None:
        self.healthy = False


@dataclass
class SourceCluster:
    servers: dict[str, SourceServer]
    primary_id: str

    def __post_init__(self) -> None:
        if self.primary_id not in self.servers:
            raise ValueError("primary source server is missing")

    @property
    def primary(self) -> SourceServer:
        return self.servers[self.primary_id]

    def snapshot(self, snapshot_id: str) -> SourceSnapshot:
        for server in self.servers.values():
            if snapshot_id in server.snapshots:
                return server.snapshots[snapshot_id]
        raise KeyError(f"unknown source snapshot {snapshot_id}")

    def pin_snapshot(self, snapshot_id: str, job_id: str) -> SourceSnapshot:
        snapshot = self.snapshot(snapshot_id)
        snapshot.pinned_by.add(job_id)
        return snapshot

    def unpin_snapshot(self, snapshot_id: str, job_id: str) -> None:
        snapshot = self.snapshot(snapshot_id)
        snapshot.pinned_by.discard(job_id)

    def select_source_after_failure(
        self,
        current_server_id: str,
        snapshot_id: str,
        *,
        switch_count: int,
        max_switches: int,
    ) -> tuple[SourceServer, SourceSnapshot]:
        if switch_count >= max_switches:
            raise SnapshotMismatch(
                f"source switch budget exhausted for snapshot {snapshot_id}"
            )
        expected = self.snapshot(snapshot_id).manifest_hash
        candidates = [
            server
            for server in self.servers.values()
            if server.healthy
            and server.server_id != current_server_id
            and snapshot_id in server.snapshots
        ]
        if not candidates:
            raise SnapshotMismatch(
                f"no healthy alternate source for snapshot {snapshot_id}"
            )
        chosen = candidates[0]
        snapshot = chosen.get_snapshot(snapshot_id)
        if snapshot.manifest_hash != expected:
            raise SnapshotMismatch(
                "alternate source presented a different snapshot manifest"
            )
        return chosen, snapshot
