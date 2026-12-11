"""Domain objects for an NFS copy offload/fallback validation world."""

from __future__ import annotations

import hashlib
import json
import sys
from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class CopyPath(str, Enum):
    """The single execution path currently authorized for a task."""

    SERVER_OFFLOAD = "server_side_offload"
    CLIENT_READ_WRITE = "client_read_write"


class JobStatus(str, Enum):
    CREATED = "created"
    RUNNING = "running"
    CANCELLING = "cancelling"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"


TERMINAL_JOB_STATUSES = frozenset(
    {JobStatus.COMPLETED, JobStatus.FAILED, JobStatus.CANCELLED}
)


class AttemptStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    CANCEL_REQUESTED = "cancel_requested"
    CANCELLED = "cancelled"
    TIMED_OUT = "timed_out"
    SUCCEEDED = "succeeded"
    FENCED = "fenced"
    FAILED = "failed"


TERMINAL_ATTEMPT_STATUSES = frozenset(
    {
        AttemptStatus.CANCELLED,
        AttemptStatus.TIMED_OUT,
        AttemptStatus.SUCCEEDED,
        AttemptStatus.FENCED,
        AttemptStatus.FAILED,
    }
)


class TokenStatus(str, Enum):
    ACTIVE = "active"
    CONSUMED = "consumed"
    REVOKED = "revoked"


class LeaseStatus(str, Enum):
    ACTIVE = "active"
    RELEASED = "released"
    REVOKED = "revoked"
    EXPIRED = "expired"


class LockStatus(str, Enum):
    ACTIVE = "active"
    RELEASED = "released"


class WaiterStatus(str, Enum):
    WAITING = "waiting"
    GRANTED = "granted"
    CANCELLED = "cancelled"


class StagingState(str, Enum):
    OPEN = "open"
    VERIFIED = "verified"
    COMMITTED = "committed"
    ABORTED = "aborted"
    FENCED = "fenced"


class TimeoutLayer(str, Enum):
    SOURCE = "source_server"
    TARGET = "target_server"
    CLIENT = "client"
    DEADLINE = "deadline"


@dataclass(frozen=True)
class AclEntry:
    principal: str
    permissions: tuple[str, ...]
    allow: bool = True

    def fingerprint(self) -> str:
        payload = {
            "principal": self.principal,
            "permissions": tuple(sorted(self.permissions)),
            "allow": self.allow,
        }
        return hashlib.sha256(
            json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()

    @property
    def memory_bytes(self) -> int:
        return 96 + len(self.principal.encode()) + sum(len(p) for p in self.permissions)


@dataclass(frozen=True)
class FileAttributes:
    mode: int = 0o644
    uid: int = 1000
    gid: int = 1000
    size: int = 0
    mtime_ns: int = 0
    ctime_ns: int = 0
    xattrs: dict[str, str] = field(default_factory=dict)

    def fingerprint(self) -> str:
        payload = {
            "mode": self.mode,
            "uid": self.uid,
            "gid": self.gid,
            "size": self.size,
            "mtime_ns": self.mtime_ns,
            "ctime_ns": self.ctime_ns,
            "xattrs": tuple(sorted(self.xattrs.items())),
        }
        return hashlib.sha256(
            json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()

    @property
    def memory_bytes(self) -> int:
        return 256 + sum(
            len(k.encode()) + len(v.encode()) for k, v in self.xattrs.items()
        )


def metadata_fingerprint(attrs: FileAttributes, acl: tuple[AclEntry, ...]) -> str:
    raw = attrs.fingerprint().encode() + b"|" + b"|".join(
        entry.fingerprint().encode() for entry in acl
    )
    return hashlib.sha256(raw).hexdigest()


@dataclass(frozen=True)
class Chunk:
    index: int
    offset: int
    length: int
    digest: str
    payload: bytes

    @property
    def end(self) -> int:
        return self.offset + self.length

    @property
    def memory_bytes(self) -> int:
        return sys.getsizeof(self.payload) + 128


def make_chunk(index: int, offset: int, payload: bytes) -> Chunk:
    return Chunk(
        index=index,
        offset=offset,
        length=len(payload),
        digest=hashlib.sha256(payload).hexdigest(),
        payload=payload,
    )


@dataclass
class SourceSnapshot:
    snapshot_id: str
    path: str
    attrs: FileAttributes
    acl: tuple[AclEntry, ...]
    chunks: tuple[Chunk, ...]
    created_at: float = 0.0
    pinned_by: set[str] = field(default_factory=set)

    def __post_init__(self) -> None:
        expected_offset = 0
        for chunk in self.chunks:
            if chunk.offset != expected_offset:
                raise ValueError(f"chunk {chunk.index} has a gap or reordering")
            if chunk.length != len(chunk.payload):
                raise ValueError(f"chunk {chunk.index} length does not match payload")
            if chunk.digest != hashlib.sha256(chunk.payload).hexdigest():
                raise ValueError(f"chunk {chunk.index} digest mismatch")
            expected_offset += chunk.length
        if self.attrs.size != expected_offset:
            raise ValueError("FileAttributes.size does not match snapshot chunks")
        self.data_fingerprint = hashlib.sha256(
            "".join(f"{chunk.index}:{chunk.digest}:{chunk.length}" for chunk in self.chunks).encode()
        ).hexdigest()
        self.metadata_fingerprint = metadata_fingerprint(self.attrs, self.acl)
        self.manifest_hash = hashlib.sha256(
            f"{self.snapshot_id}|{self.path}|{self.data_fingerprint}|{self.metadata_fingerprint}".encode()
        ).hexdigest()

    @property
    def size(self) -> int:
        return self.attrs.size

    def read_at(self, offset: int, length: int) -> bytes:
        result = bytearray()
        for chunk in self.chunks:
            start = max(offset, chunk.offset)
            end = min(offset + length, chunk.end)
            if start < end:
                result.extend(chunk.payload[start - chunk.offset : end - chunk.offset])
        return bytes(result)

    def chunk(self, index: int) -> Chunk:
        return self.chunks[index]

    @property
    def memory_bytes(self) -> int:
        return sum(chunk.memory_bytes for chunk in self.chunks) + 512


@dataclass(frozen=True)
class CopyRequest:
    snapshot_id: str = "snap-1"
    source_path: str = "/data/source.bin"
    target_path: str = "/mnt/dst/source.bin"
    job_id: str | None = None
    expected_target_version: str | None = None
    client_request_id: str | None = None
    deadline_seconds: float = 60.0
    allow_offload: bool = True
    allow_client_fallback: bool = True
    token_id: str | None = None


@dataclass
class CopyToken:
    token_id: str
    job_id: str
    snapshot_id: str
    target_version_id: str
    epoch: int
    issued_at: float
    owner_task: str = "nfs-copy-coordinator"
    status: TokenStatus = TokenStatus.ACTIVE

    @property
    def memory_bytes(self) -> int:
        return 224 + sum(
            len(value.encode())
            for value in (
                self.token_id,
                self.job_id,
                self.snapshot_id,
                self.target_version_id,
                self.owner_task,
            )
        )


@dataclass
class ProgressInterval:
    job_id: str
    chunk_index: int
    start: int
    end: int
    digest: str
    bytes_transferred: int
    updated_at: float
    state: str = "transferred"

    @property
    def key(self) -> tuple[str, int]:
        return self.job_id, self.chunk_index

    @property
    def memory_bytes(self) -> int:
        return 192 + len(self.job_id.encode()) + len(self.digest.encode())


@dataclass
class Lease:
    lease_id: str
    scope: str
    path: str
    job_id: str
    token_id: str
    epoch: int
    acquired_at: float
    expires_at: float
    status: LeaseStatus = LeaseStatus.ACTIVE

    def is_valid(self, now: float) -> bool:
        return self.status is LeaseStatus.ACTIVE and now < self.expires_at

    @property
    def memory_bytes(self) -> int:
        return 256 + sum(
            len(value.encode())
            for value in (self.lease_id, self.scope, self.path, self.job_id, self.token_id)
        )


@dataclass
class RangeLock:
    lock_id: str
    path: str
    start: int
    end: int
    job_id: str
    token_id: str
    epoch: int
    acquired_at: float
    mode: str = "exclusive"
    status: LockStatus = LockStatus.ACTIVE

    def overlaps(self, other: RangeLock) -> bool:
        return self.path == other.path and self.start < other.end and other.start < self.end

    @property
    def memory_bytes(self) -> int:
        return 256 + sum(
            len(value.encode())
            for value in (self.lock_id, self.path, self.job_id, self.token_id)
        )


@dataclass
class Waiter:
    waiter_id: str
    kind: str
    resource_key: str
    job_id: str
    requested_at: float
    deadline_at: float
    status: WaiterStatus = WaiterStatus.WAITING
    reason: str = "resource_busy"

    @property
    def memory_bytes(self) -> int:
        return 192 + sum(
            len(value.encode())
            for value in (self.waiter_id, self.kind, self.resource_key, self.job_id, self.reason)
        )


@dataclass
class CopyEvent:
    seq: int
    time: float
    kind: str
    message: str = ""
    details: dict[str, Any] = field(default_factory=dict)

    @property
    def memory_bytes(self) -> int:
        return 256 + len(self.kind) + len(self.message) + sum(
            len(str(key)) + len(str(value)) for key, value in self.details.items()
        )


@dataclass
class Attempt:
    attempt_id: str
    epoch: int
    path: CopyPath
    snapshot_id: str
    target_version_id: str
    staging_id: str
    token_id: str
    source_server_id: str | None = None
    target_endpoint_id: str | None = None
    state: AttemptStatus = AttemptStatus.PENDING
    started_at: float | None = None
    ended_at: float | None = None
    next_index: int = 0
    transferred_bytes: int = 0
    source_switch: bool = False
    target_switch: bool = False
    explicit_retry: bool = False
    cancel_requested: bool = False
    cancel_acknowledged: bool = False
    failure_layer: TimeoutLayer | None = None
    failure_reason: str | None = None
    remote_op_id: str | None = None

    @property
    def is_terminal(self) -> bool:
        return self.state in TERMINAL_ATTEMPT_STATUSES


@dataclass
class CopyJob:
    job_id: str
    request: CopyRequest
    target_version_id: str
    snapshot_id: str
    manifest_hash: str
    created_at: float
    status: JobStatus = JobStatus.CREATED
    updated_at: float = 0.0
    current_epoch: int = 1
    attempts: list[Attempt] = field(default_factory=list)
    active_attempt_id: str | None = None
    events: list[CopyEvent] = field(default_factory=list)
    event_seq: int = 0
    commit_count: int = 0
    committed_version_id: str | None = None
    committed_path: str | None = None
    source_switch_count: int = 0
    target_switch_count: int = 0
    fallback_count: int = 0
    client_timeout: bool = False
    user_cancelled: bool = False
    cancel_requested: bool = False
    cleanup_done: bool = False
    total_unique_bytes: int = 0
    last_error: str | None = None
    fault_script: list[Any] = field(default_factory=list)

    @property
    def active_attempt(self) -> Attempt | None:
        if self.active_attempt_id is None:
            return None
        for attempt in self.attempts:
            if attempt.attempt_id == self.active_attempt_id:
                return attempt
        return None

    def event_kinds(self) -> list[str]:
        return [event.kind for event in self.events]

    def has_event(self, kind: str) -> bool:
        return any(event.kind == kind for event in self.events)

    def events_of(self, kind: str) -> list[CopyEvent]:
        return [event for event in self.events if event.kind == kind]


@dataclass
class CopyResult:
    job_id: str
    status: JobStatus
    target_path: str
    target_version_id: str | None
    snapshot_id: str
    manifest_hash: str | None
    path_used: CopyPath | None
    attempts: int
    source_switches: int
    target_switches: int
    fallback_used: bool
    chunks: int
    bytes_copied: int
    elapsed_seconds: float
    throughput_bps: float
    commit_count: int
    violations: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "job_id": self.job_id,
            "status": self.status.value,
            "target_path": self.target_path,
            "target_version_id": self.target_version_id,
            "snapshot_id": self.snapshot_id,
            "manifest_hash": self.manifest_hash,
            "path_used": self.path_used.value if self.path_used else None,
            "attempts": self.attempts,
            "source_switches": self.source_switches,
            "target_switches": self.target_switches,
            "fallback_used": self.fallback_used,
            "chunks": self.chunks,
            "bytes_copied": self.bytes_copied,
            "elapsed_seconds": self.elapsed_seconds,
            "throughput_bps": self.throughput_bps,
            "commit_count": self.commit_count,
            "violations": list(self.violations),
        }
