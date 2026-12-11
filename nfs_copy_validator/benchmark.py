"""Deterministic completion-rate and throughput SLO benchmark."""

from __future__ import annotations

import random
from dataclasses import dataclass, field

from .engine import CopyCoordinator, TransferRates
from .errors import TokenReused
from .limits import ResourceLimits
from .model import CopyRequest
from .scenarios import build_world, deterministic_content
from .transport import ChunkFault, TimeoutLayer
from .validator import validate_completed_job


@dataclass(frozen=True)
class BenchmarkConfig:
    jobs: int = 120
    content_bytes: int = 1024 * 1024
    chunk_size: int = 64 * 1024
    seed: int = 82020
    min_success_rate: float = 0.99
    min_throughput_ratio: float = 0.75


@dataclass
class WorkloadMetrics:
    name: str
    jobs: int
    succeeded: int
    failed: int
    success_rate: float
    unique_bytes: int
    elapsed_seconds: float
    throughput_bps: float
    source_switches: int
    target_switches: int
    fallbacks: int
    explicit_retries: int
    max_source_switches_per_job: int
    token_reuse_blocked: int
    unrelated_accesses: int
    validation_failures: int
    peak_registry_entries: dict[str, int]
    current_registry_entries: dict[str, int]
    violations: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, object]:
        return dict(self.__dict__)


@dataclass
class BenchmarkReport:
    config: BenchmarkConfig
    baseline: WorkloadMetrics
    resilient: WorkloadMetrics
    throughput_ratio: float
    success_rate_ok: bool
    throughput_ok: bool
    source_retry_bound_ok: bool
    validation_ok: bool
    resource_bound_ok: bool
    unrelated_access_ok: bool
    ok: bool

    def to_dict(self) -> dict[str, object]:
        return {
            "config": self.config.__dict__,
            "baseline": self.baseline.to_dict(),
            "resilient": self.resilient.to_dict(),
            "throughput_ratio": self.throughput_ratio,
            "thresholds": {
                "min_success_rate": self.config.min_success_rate,
                "min_throughput_ratio": self.config.min_throughput_ratio,
            },
            "checks": {
                "success_rate": self.success_rate_ok,
                "throughput_ratio": self.throughput_ok,
                "source_retry_bound": self.source_retry_bound_ok,
                "validation": self.validation_ok,
                "resource_bounds": self.resource_bound_ok,
                "unrelated_access": self.unrelated_access_ok,
                "overall": self.ok,
            },
        }


def _fault_script_for_index(index: int) -> tuple[ChunkFault, ...] | None:
    if index % 25 == 0:
        return (ChunkFault(after_chunks=2, layer=TimeoutLayer.SOURCE, cancel_ack=True),)
    if index % 31 == 7:
        return (ChunkFault(after_chunks=3, layer=TimeoutLayer.TARGET, cancel_ack=True),)
    if index % 47 == 13:
        return (
            ChunkFault(after_chunks=1, layer=TimeoutLayer.SOURCE, cancel_ack=True),
            ChunkFault(after_chunks=2, layer=TimeoutLayer.SOURCE, cancel_ack=True),
        )
    return None


def run_workload(
    config: BenchmarkConfig,
    *,
    name: str,
    faulty: bool,
) -> WorkloadMetrics:
    content = deterministic_content(config.content_bytes, seed=config.seed)
    world = build_world(
        content=content,
        snapshot_id="snap-bench",
        source_path="/data/bench.bin",
        target_path="/mnt/dst/bench-template.bin",
        chunk_size=config.chunk_size,
    )
    limits = ResourceLimits(max_jobs=config.jobs + 8)
    coordinator = CopyCoordinator(
        world.sources,
        world.targets,
        limits=limits,
        rates=TransferRates(),
    )
    rng = random.Random(config.seed)

    succeeded = 0
    source_switches = 0
    target_switches = 0
    fallbacks = 0
    explicit_retries = 0
    max_source_switches = 0
    token_reuse_blocked = 0
    unrelated_accesses = 0
    validation_failures = 0
    violations: list[str] = []

    for index in range(config.jobs):
        target_path = f"/mnt/dst/bench/file-{index:04d}.bin"
        request = CopyRequest(
            job_id=f"job-{name}-{index:04d}",
            snapshot_id="snap-bench",
            source_path="/data/bench.bin",
            target_path=target_path,
            deadline_seconds=120.0,
        )
        script = _fault_script_for_index(index) if faulty else None
        job = coordinator.start_copy(request, fault_script=script)

        if faulty and index % 17 == 0:
            try:
                coordinator.admit_token(
                    job.active_attempt.token_id,
                    f"rogue-task-{index}",
                )
            except TokenReused:
                token_reuse_blocked += 1
            else:
                violations.append(f"token reuse was accepted for job {job.job_id}")

        result = coordinator.run_job(job.job_id)
        report = validate_completed_job(
            job,
            world.sources,
            world.fs,
            coordinator.resources,
        )
        if not report.ok:
            validation_failures += 1
            violations.extend(
                f"{job.job_id}: {finding.code}: {finding.message}"
                for finding in report.findings
            )
        if result.status.value == "completed":
            succeeded += 1
        else:
            violations.append(f"{job.job_id} ended as {result.status.value}")

        source_switches += result.source_switches
        target_switches += result.target_switches
        fallbacks += int(result.fallback_used)
        explicit_retries += max(0, result.attempts - 1 - int(result.fallback_used))
        max_source_switches = max(max_source_switches, result.source_switches)

        if world.fs.read_file(world.unrelated_path) == world.unrelated_content:
            unrelated_accesses += 1
        else:
            violations.append(f"unrelated file changed during job {index}")

        rng.random()

    elapsed = coordinator.now()
    unique_bytes = config.jobs * config.content_bytes
    throughput = unique_bytes / elapsed if elapsed > 0 else 0.0
    peak_entries = {
        "tokens": coordinator.resources.tokens.peak_entries,
        "progress_intervals": coordinator.resources.progress.peak_entries,
        "leases": coordinator.resources.leases.peak_entries,
        "range_locks": coordinator.resources.range_locks.peak_entries,
        "waiters": coordinator.resources.waiters.peak_entries,
    }
    current_entries = {
        "tokens": len(coordinator.resources.tokens),
        "progress_intervals": len(coordinator.resources.progress),
        "leases": len(coordinator.resources.leases),
        "range_locks": len(coordinator.resources.range_locks),
        "waiters": len(coordinator.resources.waiters),
    }
    return WorkloadMetrics(
        name=name,
        jobs=config.jobs,
        succeeded=succeeded,
        failed=config.jobs - succeeded,
        success_rate=succeeded / config.jobs,
        unique_bytes=unique_bytes,
        elapsed_seconds=elapsed,
        throughput_bps=throughput,
        source_switches=source_switches,
        target_switches=target_switches,
        fallbacks=fallbacks,
        explicit_retries=explicit_retries,
        max_source_switches_per_job=max_source_switches,
        token_reuse_blocked=token_reuse_blocked,
        unrelated_accesses=unrelated_accesses,
        validation_failures=validation_failures,
        peak_registry_entries=peak_entries,
        current_registry_entries=current_entries,
        violations=violations,
    )


def run_benchmark(config: BenchmarkConfig | None = None) -> BenchmarkReport:
    config = config or BenchmarkConfig()
    baseline = run_workload(config, name="baseline", faulty=False)
    resilient = run_workload(config, name="resilient", faulty=True)
    ratio = (
        resilient.throughput_bps / baseline.throughput_bps
        if baseline.throughput_bps > 0
        else 0.0
    )
    success_rate_ok = resilient.success_rate >= config.min_success_rate
    throughput_ok = ratio >= config.min_throughput_ratio
    source_retry_bound_ok = resilient.max_source_switches_per_job <= 1
    validation_ok = resilient.validation_failures == 0 and not resilient.violations
    limit_by_registry = {
        "tokens": "max_tokens",
        "progress_intervals": "max_progress_intervals",
        "leases": "max_leases",
        "range_locks": "max_range_locks",
        "waiters": "max_waiters",
    }
    default_limits = ResourceLimits()
    resource_bound_ok = all(
        value == 0 for value in resilient.current_registry_entries.values()
    )
    resource_bound_ok = resource_bound_ok and all(
        peak <= getattr(default_limits, limit_field)
        for registry_name, peak in resilient.peak_registry_entries.items()
        for limit_field in [limit_by_registry[registry_name]]
    )
    unrelated_access_ok = resilient.unrelated_accesses == config.jobs
    ok = (
        success_rate_ok
        and throughput_ok
        and source_retry_bound_ok
        and validation_ok
        and resource_bound_ok
        and unrelated_access_ok
    )
    return BenchmarkReport(
        config=config,
        baseline=baseline,
        resilient=resilient,
        throughput_ratio=ratio,
        success_rate_ok=success_rate_ok,
        throughput_ok=throughput_ok,
        source_retry_bound_ok=source_retry_bound_ok,
        validation_ok=validation_ok,
        resource_bound_ok=resource_bound_ok,
        unrelated_access_ok=unrelated_access_ok,
        ok=ok,
    )
