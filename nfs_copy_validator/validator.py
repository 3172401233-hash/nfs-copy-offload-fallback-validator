"""Independent invariant checks for a completed NFS copy job."""

from __future__ import annotations

from dataclasses import dataclass, field

from .model import CopyJob, JobStatus
from .resources import ResourceManager
from .snapshot import SourceCluster
from .destination import TargetFileSystem


@dataclass(frozen=True)
class ValidationFinding:
    code: str
    message: str


@dataclass
class ValidationReport:
    ok: bool = True
    findings: list[ValidationFinding] = field(default_factory=list)
    checks: dict[str, bool] = field(default_factory=dict)
    metrics: dict[str, object] = field(default_factory=dict)

    def fail(self, code: str, message: str) -> None:
        self.ok = False
        self.findings.append(ValidationFinding(code, message))

    def check(self, name: str, condition: bool, message: str = "") -> bool:
        self.checks[name] = bool(condition)
        if not condition:
            self.fail(name, message or name)
        return condition


def validate_completed_job(
    job: CopyJob,
    sources: SourceCluster,
    target_fs: TargetFileSystem,
    resources: ResourceManager | None = None,
) -> ValidationReport:
    """Check one job's final state and event ordering against the brief."""

    report = ValidationReport()
    snapshot = sources.snapshot(job.snapshot_id)
    report.metrics.update(
        {
            "job_id": job.job_id,
            "status": job.status.value,
            "attempts": len(job.attempts),
            "commits": job.commit_count,
            "source_switches": job.source_switch_count,
            "target_switches": job.target_switch_count,
            "fallback_count": job.fallback_count,
            "events": len(job.events),
        }
    )

    if job.status is JobStatus.COMPLETED:
        report.check("exactly_one_commit", job.commit_count == 1, "job committed zero or multiple times")
        commits = job.events_of("target_committed")
        report.check("exactly_one_commit_event", len(commits) == 1, "commit event count is not one")
        if commits:
            commit = commits[0]
            report.check(
                "commit_uses_pinned_snapshot",
                commit.details.get("snapshot") == job.snapshot_id
                and commit.details.get("manifest") == job.manifest_hash,
                "commit did not use the pinned snapshot manifest",
            )
            report.check(
                "commit_version_matches_job",
                commit.details.get("target_version") == job.target_version_id,
                "commit used an undefined target version",
            )

        visible = target_fs.files.get(job.request.target_path)
        report.check("target_file_visible", visible is not None, "committed path is not visible")
        if visible is not None:
            report.check(
                "visible_manifest_matches_snapshot",
                visible.manifest_hash == snapshot.manifest_hash,
                "visible file manifest differs from source snapshot",
            )
            report.check(
                "visible_data_matches_snapshot",
                visible.read() == snapshot.read_at(0, snapshot.size),
                "visible data contains mixed or missing blocks",
            )
            report.check(
                "visible_attributes_match",
                visible.attrs == snapshot.attrs,
                "published attributes differ from snapshot",
            )
            report.check(
                "visible_acl_matches",
                visible.acl == snapshot.acl,
                "published ACL differs from snapshot",
            )
            indexes = [chunk.index for chunk in visible.chunks]
            report.check(
                "published_chunk_indexes_unique_and_complete",
                indexes == list(range(len(snapshot.chunks))),
                f"published chunk sequence invalid: {indexes}",
            )
            report.check(
                "published_version_is_explicit",
                visible.version_id == job.target_version_id,
                "visible version is not the job's explicit target version",
            )

        source_retry_events = job.events_of("source_switch_retry")
        report.check(
            "at_most_one_source_switch_retry",
            job.source_switch_count <= 1 and len(source_retry_events) <= 1,
            "source switch produced more than one explicit retry",
        )

        path_events = [event for event in job.events if event.kind == "attempt_started"]
        commit_seq = commits[0].seq if commits else None
        for event in path_events:
            if commit_seq is not None:
                report.check(
                    f"attempt_before_commit_{event.details.get('attempt')}",
                    event.seq < commit_seq,
                    "an attempt started at or after the commit",
                )

        for attempt in job.attempts:
            terminal_events = [
                event
                for event in job.events
                if event.kind in {"cancel_acknowledged", "authority_fenced", "transfer_verified"}
                and event.details.get("attempt") == attempt.attempt_id
            ]
            if attempt.state.value in {"cancelled", "fenced", "timed_out"}:
                cancel_events = [
                    event
                    for event in job.events
                    if event.kind == "remote_cancel_requested"
                    and event.details.get("attempt") == attempt.attempt_id
                ]
                report.check(
                    f"cancel_propagated_{attempt.attempt_id}",
                    bool(cancel_events),
                    "terminal remote attempt was not sent cancellation",
                )
                report.check(
                    f"terminal_remote_settled_{attempt.attempt_id}",
                    bool(terminal_events) or attempt.state.value == "timed_out",
                    "failed remote attempt lacked terminal settlement",
                )

        fallback_starts = job.events_of("client_fallback_started")
        report.check(
            "at_most_one_client_fallback",
            job.fallback_count <= 1 and len(fallback_starts) <= 1,
            "client fallback started more than once",
        )
        if fallback_starts and commits:
            fallback_seq = fallback_starts[0].seq
            retired_before_fallback = any(
                event.kind in {"cancel_acknowledged", "authority_fenced"}
                and event.seq < fallback_seq
                for event in job.events
            )
            report.check(
                "fallback_starts_after_authority_retirement",
                fallback_seq < commits[0].seq and retired_before_fallback,
                "fallback may overlap an active server-side authority",
            )

    elif job.status is JobStatus.CANCELLED:
        report.check("no_commit_after_cancel", job.commit_count == 0, "cancelled job committed")
        report.check(
            "cancel_stopped_remote",
            job.has_event("remote_cancel_requested"),
            "cancellation did not reach remote copy",
        )
    elif job.status is JobStatus.FAILED:
        report.check("failed_job_has_no_commit", job.commit_count == 0, "failed job committed")

    if resources is not None and job.cleanup_done:
        report.check(
            "job_resources_released",
            not any(token.job_id == job.job_id for token in resources.tokens.values())
            and not any(lease.job_id == job.job_id for lease in resources.leases.values())
            and not any(lock.job_id == job.job_id for lock in resources.range_locks.values())
            and not any(
                interval.job_id == job.job_id for interval in resources.progress.values()
            )
            and not any(waiter.job_id == job.job_id for waiter in resources.waiters.values()),
            "terminal job left token/progress/lock/lease/waiter state",
        )

    report.metrics["resource_usage"] = resources.usage().__dict__ if resources else None
    return report


def validate_unaffected_path_access(
    target_fs: TargetFileSystem,
    path: str,
    expected: bytes,
) -> bool:
    return target_fs.read_file(path) == expected
