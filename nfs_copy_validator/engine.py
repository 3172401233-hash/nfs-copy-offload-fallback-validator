"""Authoritative copy orchestration, timeout reconciliation and fallback."""

from __future__ import annotations

import posixpath
from dataclasses import dataclass
from enum import Enum
from typing import Sequence

from .destination import TargetCluster, TargetFileSystem
from .errors import (
    AuthorityViolation,
    CopyOperationFailed,
    LockConflict,
    ResourceLimitExceeded,
    TargetVersionConflict,
)
from .limits import ResourceLimits
from .model import (
    Attempt,
    AttemptStatus,
    CopyEvent,
    CopyJob,
    CopyPath,
    CopyRequest,
    CopyResult,
    CopyToken,
    JobStatus,
    Lease,
    ProgressInterval,
    RangeLock,
    TimeoutLayer,
)
from .resources import ResourceManager
from .snapshot import SourceCluster, SourceServer, SourceSnapshot
from .transport import ChunkFault, RemoteCopyHandle, SimulationClock


class CopyStep(str, Enum):
    CHUNK = "chunk"
    COMPLETED = "completed"
    TIMEOUT = "timeout"
    CANCELLATION = "cancellation"
    RECOVERY = "recovery"
    TERMINAL = "terminal"


@dataclass(frozen=True)
class TransferRates:
    offload_bps: float = 20_000_000.0
    client_bps: float = 12_000_000.0
    chunk_overhead_seconds: float = 0.00005


class CopyCoordinator:
    """Run one authoritative copy state machine per task."""

    def __init__(
        self,
        sources: SourceCluster,
        targets: TargetCluster,
        limits: ResourceLimits | None = None,
        clock: SimulationClock | None = None,
        rates: TransferRates | None = None,
    ) -> None:
        self.sources = sources
        self.targets = targets
        self.fs: TargetFileSystem = targets.fs
        self.limits = limits or ResourceLimits()
        self.clock = clock or SimulationClock()
        self.rates = rates or TransferRates()
        self.resources = ResourceManager(self.limits)
        self.jobs: dict[str, CopyJob] = {}
        self.results: dict[str, CopyResult] = {}
        self.handles: dict[str, RemoteCopyHandle] = {}
        self.lease_ids: dict[str, str] = {}
        self.lock_ids: dict[str, str] = {}
        self._sequence = 0

    def _id(self, prefix: str) -> str:
        self._sequence += 1
        return f"{prefix}-{self._sequence:06d}"

    def now(self) -> float:
        return self.clock()

    def advance(self, seconds: float) -> float:
        return self.clock.advance(seconds)

    def _event(
        self,
        job: CopyJob,
        kind: str,
        message: str = "",
        **details: object,
    ) -> CopyEvent:
        job.event_seq += 1
        event = CopyEvent(
            seq=job.event_seq,
            time=self.now(),
            kind=kind,
            message=message,
            details=dict(details),
        )
        job.events.append(event)
        if len(job.events) > self.limits.max_events_per_job:
            job.events.pop(0)
        job.updated_at = self.now()
        return event

    def start_copy(
        self,
        request: CopyRequest,
        fault_script: Sequence[ChunkFault] | None = None,
    ) -> CopyJob:
        job_id = request.job_id or self._id("job")
        if job_id in self.jobs:
            raise ValueError(f"copy job {job_id} already exists")
        if len(self.jobs) >= self.limits.max_jobs:
            raise ResourceLimitExceeded(
                "copy_jobs", self.limits.max_jobs, current=len(self.jobs)
            )

        snapshot = self.sources.pin_snapshot(request.snapshot_id, job_id)
        if request.token_id is not None:
            try:
                self.resources.redeem_token(request.token_id, job_id)
            except Exception:
                self.sources.unpin_snapshot(request.snapshot_id, job_id)
                raise

        current_visible = self.fs.files.get(request.target_path)
        if (
            request.expected_target_version is not None
            and current_visible is not None
            and current_visible.version_id != request.expected_target_version
        ):
            self.sources.unpin_snapshot(request.snapshot_id, job_id)
            raise TargetVersionConflict(
                f"target {request.target_path} is at "
                f"{current_visible.version_id}, expected "
                f"{request.expected_target_version}"
            )

        target_version_id = f"tv-{job_id}"
        job = CopyJob(
            job_id=job_id,
            request=request,
            target_version_id=target_version_id,
            snapshot_id=snapshot.snapshot_id,
            manifest_hash=snapshot.manifest_hash,
            created_at=self.now(),
            updated_at=self.now(),
            fault_script=list(fault_script or ()),
        )
        self.jobs[job_id] = job

        try:
            initial_path = (
                CopyPath.SERVER_OFFLOAD
                if request.allow_offload
                else CopyPath.CLIENT_READ_WRITE
            )
            self._start_attempt(
                job,
                epoch=1,
                path=initial_path,
                source_server=self.sources.primary,
                target_endpoint=self.targets.primary,
            )
        except Exception:
            self.resources.release_job(job_id)
            self.sources.unpin_snapshot(job.snapshot_id, job_id)
            self.jobs.pop(job_id, None)
            raise

        self._event(
            job,
            "job_started",
            "authoritative copy path established",
            target_version=target_version_id,
            snapshot_manifest=job.manifest_hash,
            path=initial_path.value,
        )
        return job

    def _start_attempt(
        self,
        job: CopyJob,
        *,
        epoch: int,
        path: CopyPath,
        source_server: SourceServer,
        target_endpoint,
        explicit_retry: bool = False,
        source_switch: bool = False,
        target_switch: bool = False,
    ) -> Attempt:
        snapshot = self.sources.snapshot(job.snapshot_id)
        attempt_id = f"a{epoch}"
        staging_id = f"{job.target_version_id}:{attempt_id}"
        token_id = self._id("tok")
        token = CopyToken(
            token_id=token_id,
            job_id=job.job_id,
            snapshot_id=job.snapshot_id,
            target_version_id=job.target_version_id,
            epoch=epoch,
            issued_at=self.now(),
        )
        self.resources.issue_token(token)
        self.fs.create_staging(
            staging_id=staging_id,
            version_id=job.target_version_id,
            job_id=job.job_id,
            attempt_id=attempt_id,
            epoch=epoch,
            path=job.request.target_path,
            attrs=snapshot.attrs,
            acl=snapshot.acl,
            created_at=self.now(),
        )
        attempt = Attempt(
            attempt_id=attempt_id,
            epoch=epoch,
            path=path,
            snapshot_id=job.snapshot_id,
            target_version_id=job.target_version_id,
            staging_id=staging_id,
            token_id=token_id,
            source_server_id=source_server.server_id,
            target_endpoint_id=target_endpoint.server_id,
            state=AttemptStatus.RUNNING,
            started_at=self.now(),
            explicit_retry=explicit_retry,
            source_switch=source_switch,
            target_switch=target_switch,
        )
        job.attempts.append(attempt)
        job.active_attempt_id = attempt.attempt_id
        job.current_epoch = epoch

        if epoch == 1:
            parent = posixpath.dirname(job.request.target_path) or "/"
            lease_id = self._id("lease")
            lease = Lease(
                lease_id=lease_id,
                scope="directory",
                path=parent,
                job_id=job.job_id,
                token_id=token_id,
                epoch=epoch,
                acquired_at=self.now(),
                expires_at=self.now() + self.limits.lease_ttl_seconds,
            )
            self.resources.acquire_lease(lease)
            self.lease_ids[job.job_id] = lease_id

            lock_id = self._id("lock")
            lock = RangeLock(
                lock_id=lock_id,
                path=job.request.target_path,
                start=0,
                end=snapshot.size,
                job_id=job.job_id,
                token_id=token_id,
                epoch=epoch,
                acquired_at=self.now(),
            )
            try:
                self.resources.acquire_range_lock(lock)
            except LockConflict:
                self.resources.release_lease(lease_id, job.job_id)
                raise
            self.lock_ids[job.job_id] = lock_id
        else:
            self.resources.rebind_job_authority(job.job_id, epoch, token_id)

        fault = job.fault_script.pop(0) if job.fault_script else None
        rates = (
            self.rates.client_bps
            if path is CopyPath.CLIENT_READ_WRITE
            else self.rates.offload_bps
        )
        handle = RemoteCopyHandle(
            op_id=self._id("op"),
            attempt_id=attempt.attempt_id,
            job_id=job.job_id,
            token_id=token_id,
            source_server_id=source_server.server_id,
            target_endpoint_id=target_endpoint.server_id,
            snapshot_id=job.snapshot_id,
            staging_id=staging_id,
            chunk_count=len(snapshot.chunks),
            throughput_bps=rates,
            chunk_overhead_seconds=self.rates.chunk_overhead_seconds,
            faults=(fault,) if fault is not None else (),
        )
        handle.start(self.now())
        attempt.remote_op_id = handle.op_id
        self.handles[attempt.attempt_id] = handle
        job.status = JobStatus.RUNNING

        self._event(
            job,
            "attempt_started",
            f"{path.value} attempt {epoch} started",
            attempt=attempt.attempt_id,
            epoch=epoch,
            path=path.value,
            source_server=source_server.server_id,
            target_endpoint=target_endpoint.server_id,
            token=token_id,
            source_switch=source_switch,
            target_switch=target_switch,
            explicit_retry=explicit_retry,
        )
        return attempt

    def get_job(self, job_id: str) -> CopyJob:
        return self.jobs[job_id]

    def admit_token(self, token_id: str, job_id: str) -> CopyToken:
        return self.resources.redeem_token(token_id, job_id)

    def request_cancel(
        self,
        job_id: str,
        *,
        reason: str = "explicit_cancel",
        user_initiated: bool = True,
    ) -> bool:
        job = self.jobs[job_id]
        if job.status in {JobStatus.COMPLETED, JobStatus.FAILED, JobStatus.CANCELLED}:
            return False
        job.cancel_requested = True
        job.user_cancelled = user_initiated
        job.status = JobStatus.CANCELLING
        attempt = job.active_attempt
        self._event(
            job,
            "cancel_requested",
            reason,
            reason=reason,
            user_initiated=user_initiated,
        )
        if attempt is not None and not attempt.is_terminal:
            attempt.cancel_requested = True
            handle = self.handles.get(attempt.attempt_id)
            if handle is not None:
                handle.request_cancel(self.now(), self.limits.cancel_grace_seconds)
                self._event(
                    job,
                    "remote_cancel_requested",
                    "cancel propagated to source and target copy handle",
                    attempt=attempt.attempt_id,
                    notifications=list(handle.cancel_notifications),
                )
        return True

    def note_client_timeout(self, job_id: str, reason: str = "client request timeout") -> None:
        job = self.jobs[job_id]
        attempt = job.active_attempt
        if attempt is None or attempt.is_terminal:
            return
        self._raise_timeout(job, attempt, TimeoutLayer.CLIENT, reason)

    def step_job(self, job_id: str) -> CopyStep:
        job = self.jobs[job_id]
        if job.status in {JobStatus.COMPLETED, JobStatus.FAILED, JobStatus.CANCELLED}:
            return CopyStep.TERMINAL
        attempt = job.active_attempt
        if attempt is None:
            raise CopyOperationFailed(f"job {job_id} has no active attempt")
        handle = self.handles.get(attempt.attempt_id)
        if handle is None:
            raise CopyOperationFailed(f"attempt {attempt.attempt_id} has no transport handle")

        if job.cancel_requested or attempt.cancel_requested:
            return self._step_cancellation(job, attempt, handle)

        if attempt.is_terminal:
            return self._settle_attempt(job, attempt)

        deadline = job.created_at + job.request.deadline_seconds
        if self.now() >= deadline:
            self._raise_timeout(
                job, attempt, TimeoutLayer.CLIENT, "client deadline expired"
            )
            return CopyStep.TIMEOUT

        fault = handle.due_fault()
        if fault is not None:
            self._raise_timeout(
                job,
                attempt,
                fault.layer,
                f"injected timeout after {fault.after_chunks} chunks",
            )
            return CopyStep.TIMEOUT

        snapshot = self.sources.snapshot(job.snapshot_id)
        if attempt.next_index >= len(snapshot.chunks):
            self._complete_transfer(job, attempt, snapshot)
            return CopyStep.COMPLETED

        chunk = snapshot.chunk(attempt.next_index)
        duration = handle.duration_for(chunk)
        self.clock.advance(duration)
        self.fs.write_chunk(attempt.staging_id, chunk, epoch=attempt.epoch)
        self.resources.record_progress(
            ProgressInterval(
                job_id=job.job_id,
                chunk_index=chunk.index,
                start=chunk.offset,
                end=chunk.end,
                digest=chunk.digest,
                bytes_transferred=chunk.length,
                updated_at=self.now(),
            )
        )
        handle.advance_chunk(chunk, duration)
        attempt.next_index = handle.next_index
        attempt.transferred_bytes = handle.transferred_bytes
        self._event(
            job,
            "chunk_transferred",
            f"chunk {chunk.index} staged privately",
            chunk=chunk.index,
            offset=chunk.offset,
            length=chunk.length,
            staging=attempt.staging_id,
        )

        if attempt.next_index >= len(snapshot.chunks):
            self._complete_transfer(job, attempt, snapshot)
            return CopyStep.COMPLETED
        return CopyStep.CHUNK

    def run_job(self, job_id: str, max_steps: int = 100_000) -> CopyResult:
        for _ in range(max_steps):
            job = self.jobs[job_id]
            if job.status in {JobStatus.COMPLETED, JobStatus.FAILED, JobStatus.CANCELLED}:
                return self.results[job_id]
            self.step_job(job_id)
        raise RuntimeError(f"copy job {job_id} did not reach a terminal state")

    def _complete_transfer(
        self,
        job: CopyJob,
        attempt: Attempt,
        snapshot: SourceSnapshot,
    ) -> None:
        self.fs.verify_staging(attempt.staging_id, snapshot)
        handle = self.handles.get(attempt.attempt_id)
        if handle is not None:
            handle.mark_succeeded()
        attempt.state = AttemptStatus.SUCCEEDED
        attempt.ended_at = self.now()
        self._event(
            job,
            "transfer_verified",
            "all chunks, digests, attributes and ACL match pinned snapshot",
            attempt=attempt.attempt_id,
            chunks=len(snapshot.chunks),
            bytes=snapshot.size,
        )
        self._commit_attempt(job, attempt, snapshot)

    def _commit_attempt(
        self,
        job: CopyJob,
        attempt: Attempt,
        snapshot: SourceSnapshot,
    ) -> None:
        if job.commit_count != 0:
            raise AuthorityViolation("a copy job cannot commit twice")
        if job.current_epoch != attempt.epoch or job.active_attempt_id != attempt.attempt_id:
            raise AuthorityViolation("only the current authoritative attempt can commit")
        visible = self.fs.publish(
            attempt.staging_id,
            published_at=self.now(),
            snapshot=snapshot,
        )
        job.commit_count = 1
        job.committed_version_id = job.target_version_id
        job.committed_path = job.request.target_path
        job.total_unique_bytes = snapshot.size
        job.status = JobStatus.COMPLETED
        job.updated_at = self.now()
        self.resources.set_token_status(attempt.token_id, "consumed")
        self._event(
            job,
            "target_committed",
            "private version atomically published",
            path=visible.path,
            target_version=job.target_version_id,
            snapshot=job.snapshot_id,
            manifest=job.manifest_hash,
            path_used=attempt.path.value,
            epoch=attempt.epoch,
            chunks=len(snapshot.chunks),
            bytes=snapshot.size,
            mode=snapshot.attrs.mode,
            uid=snapshot.attrs.uid,
            gid=snapshot.attrs.gid,
            acl=[entry.principal for entry in snapshot.acl],
        )
        self._event(job, "job_completed", "copy completed with one authoritative commit")
        self._finish_job(job)
        self.results[job.job_id] = self._build_result(job)

    def _raise_timeout(
        self,
        job: CopyJob,
        attempt: Attempt,
        layer: TimeoutLayer,
        reason: str,
    ) -> None:
        attempt.state = AttemptStatus.TIMED_OUT
        attempt.failure_layer = layer
        attempt.failure_reason = reason
        job.status = JobStatus.CANCELLING
        job.last_error = reason
        if layer is TimeoutLayer.CLIENT:
            job.client_timeout = True
        handle = self.handles.get(attempt.attempt_id)
        if handle is not None:
            handle.mark_timed_out(layer)
            handle.request_cancel(self.now(), self.limits.cancel_grace_seconds)
        attempt.cancel_requested = True
        self._event(job, "timeout", reason, layer=layer.value, attempt=attempt.attempt_id)
        self._event(
            job,
            "remote_cancel_requested",
            "timeout cancellation propagated to remote copy",
            attempt=attempt.attempt_id,
            layer=layer.value,
            notifications=list(handle.cancel_notifications) if handle else [],
        )

    def _step_cancellation(
        self,
        job: CopyJob,
        attempt: Attempt,
        handle: RemoteCopyHandle,
    ) -> CopyStep:
        if attempt.path is CopyPath.CLIENT_READ_WRITE:
            handle.acknowledge_cancel()
            attempt.cancel_acknowledged = True
            attempt.state = AttemptStatus.CANCELLED
            attempt.ended_at = self.now()
            self._event(
                job,
                "cancel_acknowledged",
                "client read/write loop stopped",
                attempt=attempt.attempt_id,
            )
            return self._settle_attempt(job, attempt)

        fault = handle.fault_map.get(handle.next_index)
        if not handle.cancel_acknowledged and fault is not None and fault.cancel_ack:
            handle.acknowledge_cancel()
        elif not handle.cancel_acknowledged:
            deadline = handle.cancel_deadline_at or (
                self.now() + self.limits.cancel_grace_seconds
            )
            if self.now() >= deadline:
                self._fence_attempt(job, attempt, "remote cancel not acknowledged before grace")
                return self._settle_attempt(job, attempt)
            self.clock.advance(max(0.0, deadline - self.now()))
            return CopyStep.CANCELLATION

        attempt.cancel_acknowledged = True
        attempt.state = AttemptStatus.CANCELLED
        attempt.ended_at = self.now()
        self._event(
            job,
            "cancel_acknowledged",
            "remote copy terminal after cancellation",
            attempt=attempt.attempt_id,
            op=handle.op_id,
        )
        return self._settle_attempt(job, attempt)

    def _fence_attempt(
        self,
        job: CopyJob,
        attempt: Attempt,
        reason: str,
    ) -> None:
        self.fs.fence_staging(attempt.staging_id)
        handle = self.handles.get(attempt.attempt_id)
        if handle is not None:
            handle.mark_fenced()
        attempt.state = AttemptStatus.FENCED
        attempt.ended_at = self.now()
        attempt.failure_reason = reason
        self.resources.set_token_status(attempt.token_id, "revoked")
        self._event(
            job,
            "authority_fenced",
            reason,
            attempt=attempt.attempt_id,
            epoch=attempt.epoch,
            token=attempt.token_id,
        )

    def _settle_attempt(self, job: CopyJob, attempt: Attempt) -> CopyStep:
        if job.status is JobStatus.COMPLETED:
            return CopyStep.TERMINAL
        if attempt.state is AttemptStatus.SUCCEEDED:
            snapshot = self.sources.snapshot(job.snapshot_id)
            self._commit_attempt(job, attempt, snapshot)
            return CopyStep.TERMINAL

        if attempt.state is not AttemptStatus.FENCED:
            self.fs.abort_staging(attempt.staging_id)
        token = self.resources.tokens.get(attempt.token_id)
        if token is not None and token.status.value == "active":
            self.resources.set_token_status(attempt.token_id, "revoked")
        self._event(
            job,
            "attempt_terminal",
            attempt.state.value,
            attempt=attempt.attempt_id,
            layer=attempt.failure_layer.value if attempt.failure_layer else None,
        )

        if job.user_cancelled:
            self._finish_cancelled(job)
            return CopyStep.TERMINAL

        next_epoch = job.current_epoch + 1
        if (
            attempt.path is CopyPath.SERVER_OFFLOAD
            and attempt.failure_layer is TimeoutLayer.SOURCE
            and job.source_switch_count < self.limits.max_source_switches
            and job.request.allow_offload
        ):
            source_server, _ = self.sources.select_source_after_failure(
                attempt.source_server_id or self.sources.primary_id,
                job.snapshot_id,
                switch_count=job.source_switch_count,
                max_switches=self.limits.max_source_switches,
            )
            job.source_switch_count += 1
            target_endpoint = self.targets.endpoints[attempt.target_endpoint_id]
            self._start_attempt(
                job,
                epoch=next_epoch,
                path=CopyPath.SERVER_OFFLOAD,
                source_server=source_server,
                target_endpoint=target_endpoint,
                explicit_retry=True,
                source_switch=True,
            )
            self._event(
                job,
                "source_switch_retry",
                "one explicit retry on alternate source from same snapshot",
                source=source_server.server_id,
                snapshot=job.snapshot_id,
                retry_number=job.source_switch_count,
            )
            return CopyStep.RECOVERY

        if (
            attempt.path is CopyPath.SERVER_OFFLOAD
            and attempt.failure_layer is TimeoutLayer.TARGET
            and job.target_switch_count < self.limits.max_target_switches
            and job.request.allow_offload
        ):
            target_endpoint = self.targets.select_after_failure(
                attempt.target_endpoint_id or self.targets.primary_id
            )
            source_server = self.sources.servers[
                attempt.source_server_id or self.sources.primary_id
            ]
            job.target_switch_count += 1
            self._start_attempt(
                job,
                epoch=next_epoch,
                path=CopyPath.SERVER_OFFLOAD,
                source_server=source_server,
                target_endpoint=target_endpoint,
                explicit_retry=True,
                target_switch=True,
            )
            self._event(
                job,
                "target_switch_retry",
                "one explicit retry on alternate target endpoint",
                target=target_endpoint.server_id,
                retry_number=job.target_switch_count,
            )
            return CopyStep.RECOVERY

        if job.request.allow_client_fallback and job.fallback_count < 1:
            job.fallback_count += 1
            source_server = self._select_client_source(job, attempt)
            target_endpoint = self.targets.primary
            self._start_attempt(
                job,
                epoch=next_epoch,
                path=CopyPath.CLIENT_READ_WRITE,
                source_server=source_server,
                target_endpoint=target_endpoint,
            )
            self._event(
                job,
                "client_fallback_started",
                "single client read/write path writes a fresh staging from offset zero",
                epoch=next_epoch,
                source=source_server.server_id,
                target=target_endpoint.server_id,
                snapshot=job.snapshot_id,
            )
            return CopyStep.RECOVERY

        job.status = JobStatus.FAILED
        job.last_error = f"no safe recovery path after {len(job.attempts)} attempts"
        self._event(job, "job_failed", job.last_error)
        self._finish_job(job)
        self.results[job.job_id] = self._build_result(job)
        return CopyStep.TERMINAL

    def _select_client_source(self, job: CopyJob, attempt: Attempt) -> SourceServer:
        candidate = self.sources.servers.get(attempt.source_server_id or "")
        if (
            candidate is not None
            and candidate.healthy
            and job.snapshot_id in candidate.snapshots
        ):
            return candidate
        for server in self.sources.servers.values():
            if server.healthy and job.snapshot_id in server.snapshots:
                return server
        return self.sources.primary

    def _finish_cancelled(self, job: CopyJob) -> None:
        job.status = JobStatus.CANCELLED
        self._event(
            job,
            "job_cancelled",
            "all remote copies stopped and resources released",
        )
        self._finish_job(job)
        self.results[job.job_id] = self._build_result(job)

    def _finish_job(self, job: CopyJob) -> None:
        for attempt in job.attempts:
            self.handles.pop(attempt.attempt_id, None)
        self.resources.release_job(job.job_id)
        self.sources.unpin_snapshot(job.snapshot_id, job.job_id)
        job.cleanup_done = True

    def _build_result(self, job: CopyJob) -> CopyResult:
        snapshot = self.sources.snapshot(job.snapshot_id)
        committed_attempt = job.active_attempt
        path_used = committed_attempt.path if committed_attempt is not None else None
        elapsed = max(0.0, self.now() - job.created_at)
        throughput = job.total_unique_bytes / elapsed if elapsed > 0 else 0.0
        return CopyResult(
            job_id=job.job_id,
            status=job.status,
            target_path=job.request.target_path,
            target_version_id=job.committed_version_id,
            snapshot_id=job.snapshot_id,
            manifest_hash=job.manifest_hash,
            path_used=path_used,
            attempts=len(job.attempts),
            source_switches=job.source_switch_count,
            target_switches=job.target_switch_count,
            fallback_used=job.fallback_count > 0,
            chunks=len(snapshot.chunks),
            bytes_copied=job.total_unique_bytes,
            elapsed_seconds=elapsed,
            throughput_bps=throughput,
            commit_count=job.commit_count,
        )
