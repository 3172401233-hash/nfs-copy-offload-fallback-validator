"""Private staging versions and atomic destination publication."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from typing import Any

from .errors import AuthorityViolation, StagingError
from .model import (
    AclEntry,
    Chunk,
    FileAttributes,
    SourceSnapshot,
    StagingState,
)


@dataclass
class StagedChunk:
    index: int
    offset: int
    length: int
    digest: str
    payload: bytes


@dataclass
class StagingVersion:
    staging_id: str
    version_id: str
    job_id: str
    attempt_id: str
    epoch: int
    path: str
    attrs: FileAttributes
    acl: tuple[AclEntry, ...]
    created_at: float
    state: StagingState = StagingState.OPEN
    fenced: bool = False
    chunks: dict[int, StagedChunk] = field(default_factory=dict)

    def write_chunk(self, chunk: Chunk) -> bool:
        if self.fenced or self.state in {
            StagingState.COMMITTED,
            StagingState.ABORTED,
        }:
            raise StagingError(f"staging {self.staging_id} is closed")
        existing = self.chunks.get(chunk.index)
        if existing is not None:
            if existing.digest != chunk.digest or existing.length != chunk.length:
                raise StagingError(
                    f"chunk {chunk.index} conflicts in staging {self.staging_id}"
                )
            return False
        self.chunks[chunk.index] = StagedChunk(
            index=chunk.index,
            offset=chunk.offset,
            length=chunk.length,
            digest=chunk.digest,
            payload=chunk.payload,
        )
        return True

    def verify_against(self, snapshot: SourceSnapshot) -> None:
        if self.state not in {StagingState.OPEN, StagingState.VERIFIED}:
            raise StagingError(f"staging {self.staging_id} is {self.state.value}")
        expected_indexes = {chunk.index for chunk in snapshot.chunks}
        actual_indexes = set(self.chunks)
        if actual_indexes != expected_indexes:
            missing = sorted(expected_indexes - actual_indexes)
            extra = sorted(actual_indexes - expected_indexes)
            raise StagingError(
                f"staging {self.staging_id} chunk mismatch missing={missing} extra={extra}"
            )
        for chunk in snapshot.chunks:
            staged = self.chunks[chunk.index]
            if (
                staged.digest != chunk.digest
                or staged.length != chunk.length
                or staged.payload != chunk.payload
            ):
                raise StagingError(
                    f"staging {self.staging_id} chunk {chunk.index} content mismatch"
                )
        if self.attrs != snapshot.attrs or self.acl != snapshot.acl:
            raise StagingError(
                f"staging {self.staging_id} attributes or ACL differ from snapshot"
            )
        self.state = StagingState.VERIFIED

    def fence(self) -> None:
        self.fenced = True
        if self.state not in {StagingState.COMMITTED, StagingState.ABORTED}:
            self.state = StagingState.FENCED

    def abort(self) -> None:
        self.state = StagingState.ABORTED
        self.chunks.clear()

    @property
    def received_bytes(self) -> int:
        return sum(chunk.length for chunk in self.chunks.values())

    @property
    def memory_bytes(self) -> int:
        return sum(len(chunk.payload) + 128 for chunk in self.chunks.values()) + 256


@dataclass(frozen=True)
class VisibleFile:
    path: str
    version_id: str
    snapshot_id: str
    manifest_hash: str
    attrs: FileAttributes
    acl: tuple[AclEntry, ...]
    chunks: tuple[Chunk, ...]
    content_digest: str
    published_at: float
    job_id: str
    epoch: int

    def read(self) -> bytes:
        return b"".join(chunk.payload for chunk in self.chunks)


class TargetFileSystem:
    """A versioned target namespace with private staging and atomic swap."""

    def __init__(self, max_staging_versions: int = 4096) -> None:
        self.max_staging_versions = max_staging_versions
        self.files: dict[str, VisibleFile] = {}
        self.versions: dict[str, VisibleFile] = {}
        self.staging: dict[str, StagingVersion] = {}

    def put_visible_file(self, file: VisibleFile) -> None:
        self.files[file.path] = file
        self.versions[file.version_id] = file

    def create_staging(
        self,
        *,
        staging_id: str,
        version_id: str,
        job_id: str,
        attempt_id: str,
        epoch: int,
        path: str,
        attrs: FileAttributes,
        acl: tuple[AclEntry, ...],
        created_at: float,
    ) -> StagingVersion:
        if staging_id in self.staging:
            raise StagingError(f"staging {staging_id} already exists")
        active_staging = [
            staging
            for staging in self.staging.values()
            if staging.state
            in {StagingState.OPEN, StagingState.VERIFIED, StagingState.FENCED}
        ]
        if len(active_staging) >= self.max_staging_versions:
            raise StagingError("target staging version hard limit exceeded")
        staging = StagingVersion(
            staging_id=staging_id,
            version_id=version_id,
            job_id=job_id,
            attempt_id=attempt_id,
            epoch=epoch,
            path=path,
            attrs=attrs,
            acl=tuple(acl),
            created_at=created_at,
        )
        self.staging[staging_id] = staging
        return staging

    def get_staging(self, staging_id: str) -> StagingVersion:
        try:
            return self.staging[staging_id]
        except KeyError as exc:
            raise StagingError(f"unknown staging {staging_id}") from exc

    def write_chunk(
        self,
        staging_id: str,
        chunk: Chunk,
        *,
        epoch: int | None = None,
    ) -> bool:
        staging = self.get_staging(staging_id)
        if epoch is not None and staging.epoch != epoch:
            raise AuthorityViolation(
                f"write to {staging_id} used epoch {epoch}, expected {staging.epoch}"
            )
        return staging.write_chunk(chunk)

    def verify_staging(self, staging_id: str, snapshot: SourceSnapshot) -> None:
        self.get_staging(staging_id).verify_against(snapshot)

    def publish(
        self,
        staging_id: str,
        *,
        published_at: float,
        snapshot: SourceSnapshot,
    ) -> VisibleFile:
        staging = self.get_staging(staging_id)
        if staging.state is not StagingState.VERIFIED:
            raise StagingError(
                f"cannot publish staging {staging_id} in state {staging.state.value}"
            )
        if staging.fenced:
            raise AuthorityViolation(f"staging {staging_id} was fenced")
        chunks = tuple(
            Chunk(
                index=chunk.index,
                offset=chunk.offset,
                length=chunk.length,
                digest=chunk.digest,
                payload=chunk.payload,
            )
            for _, chunk in sorted(staging.chunks.items())
        )
        content_digest = hashlib.sha256(
            b"".join(chunk.digest.encode() for chunk in chunks)
        ).hexdigest()
        visible = VisibleFile(
            path=staging.path,
            version_id=staging.version_id,
            snapshot_id=snapshot.snapshot_id,
            manifest_hash=snapshot.manifest_hash,
            attrs=staging.attrs,
            acl=staging.acl,
            chunks=chunks,
            content_digest=content_digest,
            published_at=published_at,
            job_id=staging.job_id,
            epoch=staging.epoch,
        )
        self.files[staging.path] = visible
        self.versions[staging.version_id] = visible
        staging.state = StagingState.COMMITTED
        return visible

    def fence_staging(self, staging_id: str) -> None:
        self.get_staging(staging_id).fence()

    def abort_staging(self, staging_id: str) -> None:
        self.get_staging(staging_id).abort()

    def discard_staging(self, staging_id: str) -> None:
        self.staging.pop(staging_id, None)

    def read_file(self, path: str) -> bytes:
        return self.files[path].read()


@dataclass
class TargetEndpoint:
    server_id: str
    address: str
    fs: TargetFileSystem
    generation: int = 1
    healthy: bool = True
    supports_offload: bool = True

    def mark_unhealthy(self) -> None:
        self.healthy = False


@dataclass
class TargetCluster:
    endpoints: dict[str, TargetEndpoint]
    primary_id: str

    def __post_init__(self) -> None:
        if self.primary_id not in self.endpoints:
            raise ValueError("primary target endpoint is missing")

    @property
    def primary(self) -> TargetEndpoint:
        return self.endpoints[self.primary_id]

    @property
    def fs(self) -> TargetFileSystem:
        return self.primary.fs

    def select_after_failure(self, current_server_id: str) -> TargetEndpoint:
        candidates = [
            endpoint
            for endpoint in self.endpoints.values()
            if endpoint.healthy and endpoint.server_id != current_server_id
        ]
        if not candidates:
            raise StagingError("no healthy alternate target endpoint")
        return candidates[0]


def file_to_dict(file: VisibleFile) -> dict[str, Any]:
    return {
        "path": file.path,
        "version_id": file.version_id,
        "snapshot_id": file.snapshot_id,
        "manifest_hash": file.manifest_hash,
        "mode": file.attrs.mode,
        "uid": file.attrs.uid,
        "gid": file.attrs.gid,
        "acl": [
            {"principal": entry.principal, "permissions": list(entry.permissions)}
            for entry in file.acl
        ],
        "bytes": len(file.read()),
        "content_digest": file.content_digest,
        "published_at": file.published_at,
        "job_id": file.job_id,
        "epoch": file.epoch,
    }
