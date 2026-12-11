"""Deterministic clock and scriptable server-to-server transfer handle."""

from __future__ import annotations

from dataclasses import dataclass, field

from .model import AttemptStatus, Chunk, TimeoutLayer


class SimulationClock:
    """Monotonic virtual clock advanced explicitly by the simulator."""

    def __init__(self, start: float = 0.0) -> None:
        self.now_seconds = float(start)

    def __call__(self) -> float:
        return self.now_seconds

    def now(self) -> float:
        return self.now_seconds

    def advance(self, seconds: float) -> float:
        if seconds < 0:
            raise ValueError("clock cannot move backwards")
        self.now_seconds += float(seconds)
        return self.now_seconds


@dataclass(frozen=True)
class ChunkFault:
    """A deterministic timeout injected after ``after_chunks`` transfers."""

    after_chunks: int
    layer: TimeoutLayer = TimeoutLayer.SOURCE
    cancel_ack: bool = True
    stale_write_after_fence: bool = False


@dataclass
class RemoteCopyHandle:
    op_id: str
    attempt_id: str
    job_id: str
    token_id: str
    source_server_id: str
    target_endpoint_id: str
    snapshot_id: str
    staging_id: str
    chunk_count: int
    throughput_bps: float = 20_000_000.0
    chunk_overhead_seconds: float = 0.00005
    faults: tuple[ChunkFault, ...] = ()
    state: AttemptStatus = AttemptStatus.PENDING
    next_index: int = 0
    transferred_bytes: int = 0
    elapsed_seconds: float = 0.0
    cancel_requested: bool = False
    cancel_acknowledged: bool = False
    cancel_deadline_at: float | None = None
    cancel_notifications: list[str] = field(default_factory=lambda: ["source", "target"])
    fault_map: dict[int, ChunkFault] = field(init=False, default_factory=dict)

    def __post_init__(self) -> None:
        self.fault_map = {fault.after_chunks: fault for fault in self.faults}

    def start(self, now: float) -> None:
        self.state = AttemptStatus.RUNNING
        self.started_at = now

    def due_fault(self) -> ChunkFault | None:
        return self.fault_map.get(self.next_index)

    def duration_for(self, chunk: Chunk) -> float:
        return chunk.length / self.throughput_bps + self.chunk_overhead_seconds

    def advance_chunk(self, chunk: Chunk, duration: float) -> None:
        self.next_index += 1
        self.transferred_bytes += chunk.length
        self.elapsed_seconds += duration

    def request_cancel(self, now: float, grace_seconds: float) -> None:
        self.cancel_requested = True
        if self.state is AttemptStatus.RUNNING:
            self.state = AttemptStatus.CANCEL_REQUESTED
        self.cancel_deadline_at = now + grace_seconds

    def acknowledge_cancel(self) -> None:
        self.cancel_acknowledged = True
        self.state = AttemptStatus.CANCELLED

    def cancel_deadline_reached(self, now: float) -> bool:
        return (
            self.cancel_deadline_at is not None
            and now >= self.cancel_deadline_at
        )

    def mark_timed_out(self, layer: TimeoutLayer) -> None:
        self.state = AttemptStatus.TIMED_OUT
        self.failure_layer = layer

    def mark_fenced(self) -> None:
        self.state = AttemptStatus.FENCED

    def mark_succeeded(self) -> None:
        self.state = AttemptStatus.SUCCEEDED

    failure_layer: TimeoutLayer | None = None
    started_at: float | None = None
