"""Data contracts for batch crash recovery, idempotent depot reports, and delivery arbitration.

The batch recovery layer sits in front of the seven ranking-normalization subsystems.
A *batch* is one scoring job spanning a manifest of regional depots; each depot uploads
its impressions as one or more idempotent *reports*. Reports are durable checkpoints:
after a process restart the already-reported depots never need to be re-uploaded, and the
batch is reassembled through the same deterministic pipeline as a single continuous run.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from truckpart_rank_norm.rank_weight_accum.contracts import WeightStateSnapshot
from truckpart_rank_norm.spare_norm_reducer.contracts import DepotStatShard, NormStatsSnapshot


# ---------------------------------------------------------------------------
# Status / priority vocabulary
# ---------------------------------------------------------------------------

BATCH_OPEN = "OPEN"
BATCH_RECEIVING = "RECEIVING"
BATCH_READY = "READY"
BATCH_DELIVERED = "DELIVERED"
BATCH_FAILED = "FAILED"

BATCH_STATUSES: frozenset[str] = frozenset(
    {BATCH_OPEN, BATCH_RECEIVING, BATCH_READY, BATCH_DELIVERED, BATCH_FAILED}
)

PRIORITY_HIGH = "HIGH"
PRIORITY_NORMAL = "NORMAL"
PRIORITY_LOW = "LOW"

_PRIORITY_RANK: dict[str, int] = {PRIORITY_LOW: 1, PRIORITY_NORMAL: 2, PRIORITY_HIGH: 3}

ENTRY_BATCH_CREATED = "BATCH_CREATED"
ENTRY_REPORT_RECEIVED = "DEPOT_REPORT_RECEIVED"
ENTRY_WEIGHT_BINDING = "BATCH_WEIGHT_BINDING"
ENTRY_BATCH_DELIVERY = "BATCH_DELIVERY"
ENTRY_BATCH_RETRY = "BATCH_RETRY"

BIND_PHASE_ADMISSION = "ADMISSION"
BIND_PHASE_CONCURRENT_SCORE = "CONCURRENT_SCORE"
BIND_PHASE_DELIVERY = "DELIVERY"
BIND_PHASE_REBASE = "REBASE"


class BatchRecoveryError(RuntimeError):
    """Base error for the batch recovery and delivery subsystem."""


class BatchNotFoundError(BatchRecoveryError):
    """Raised when a batch_id has no persisted batch run."""

    def __init__(self, batch_id: str) -> None:
        self.batch_id = batch_id
        super().__init__(f"batch not found: {batch_id!r}")


class BatchReportConflictError(BatchRecoveryError):
    """Raised when a report/retry reuses an idempotency identity with a different payload."""

    def __init__(self, report_id: str, detail: str = "payload hash mismatch") -> None:
        self.report_id = report_id
        super().__init__(f"depot report {report_id!r} conflicts with a previous submission: {detail}")


class BatchNotReadyError(BatchRecoveryError):
    """Raised when delivery is requested before every manifest depot has reported."""

    def __init__(self, batch_id: str, missing_depot_ids: tuple[str, ...]) -> None:
        self.batch_id = batch_id
        self.missing_depot_ids = tuple(missing_depot_ids)
        super().__init__(
            f"batch {batch_id!r} is not ready; waiting for depots: {list(self.missing_depot_ids)}"
        )


class BatchDeliveryError(BatchRecoveryError):
    """Raised when a batch cannot be delivered after bounded optimistic-lock rebases."""


def normalize_priority(priority: str | int | None) -> int:
    """Normalize a priority label or integer to a monotone rank (larger = sooner)."""
    if priority is None:
        return _PRIORITY_RANK[PRIORITY_NORMAL]
    if isinstance(priority, int):
        return max(0, int(priority))
    token = str(priority).strip().upper()
    if token in _PRIORITY_RANK:
        return _PRIORITY_RANK[token]
    try:
        return max(0, int(token))
    except ValueError as exc:
        raise BatchRecoveryError(f"unsupported priority: {priority!r}") from exc


def priority_label(rank: int) -> str:
    for label, value in _PRIORITY_RANK.items():
        if value == rank:
            return label
    return f"P{rank}"


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class BatchRecoveryConfig:
    """Tuning knobs for recovery, concurrent scoring, and the performance budget."""

    concurrent_workers: int = 4
    delivery_max_rebase_attempts: int = 8
    persist_score_rows: bool = True
    performance_ratio_limit: float = 2.0
    parity_tolerance: float = 1e-11

    def validate(self) -> None:
        if self.concurrent_workers < 1:
            raise BatchRecoveryError("concurrent_workers must be >= 1")
        if self.delivery_max_rebase_attempts < 1:
            raise BatchRecoveryError("delivery_max_rebase_attempts must be >= 1")
        if self.performance_ratio_limit <= 0:
            raise BatchRecoveryError("performance_ratio_limit must be positive")
        if self.parity_tolerance < 0.0:
            raise BatchRecoveryError("parity_tolerance must be non-negative")


# ---------------------------------------------------------------------------
# Persisted / returned records
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class BatchRunRecord:
    """Durable state of one batch scoring run."""

    batch_id: str
    idempotency_key: str
    request_hash: str
    status: str
    priority: int
    created_at: float
    updated_at: float
    expected_depot_ids: tuple[str, ...]
    received_depot_ids: tuple[str, ...]
    report_count: int = 0
    submitted_item_count: int = 0
    retry_count: int = 0
    ready_at: float | None = None
    delivered_at: float | None = None
    bound_norm_version: int | None = None
    bound_lock_rev: int | None = None
    bound_digest: str | None = None
    result_digest: str | None = None
    delivery_idem_key: str | None = None
    ledger_norm_version: int | None = None
    ledger_lock_rev: int | None = None
    delivery_shard_ids: tuple[str, ...] = ()
    note: str = ""
    replayed: bool = False

    @property
    def missing_depot_ids(self) -> tuple[str, ...]:
        expected = set(self.expected_depot_ids)
        if not expected:
            return ()
        return tuple(sorted(expected - set(self.received_depot_ids)))

    @property
    def is_ready(self) -> bool:
        return self.status == BATCH_READY or (
            bool(self.expected_depot_ids) and not self.missing_depot_ids
        )


@dataclass(frozen=True)
class DepotReportReceipt:
    """Acknowledgement for one idempotent depot report chunk."""

    batch_id: str
    depot_id: str
    report_id: str
    idempotency_key: str
    payload_hash: str
    chunk_index: int
    item_count: int
    canonical_key_count: int
    replayed: bool
    received_at: float
    batch_status: str
    received_depot_ids: tuple[str, ...]
    missing_depot_ids: tuple[str, ...]
    ready: bool


@dataclass(frozen=True)
class BatchLedgerEntry:
    """Append-only batch ledger row (the batch-local 台账)."""

    entry_id: int
    batch_id: str
    kind: str
    idempotency_key: str
    payload_hash: str
    summary: dict[str, Any] = field(default_factory=dict)
    created_at: float = 0.0


@dataclass(frozen=True)
class WeightBindingRecord:
    """A batch-scoped weight snapshot that made concurrent/rebased ranking auditable."""

    binding_id: int
    batch_id: str
    phase: str
    norm_version: int
    lock_rev: int
    weight_digest: str
    weights: tuple[float, ...]
    stats_valid_count: int
    binding_json: str
    created_at: float


@dataclass(frozen=True)
class ScoredSlot:
    """One ranked slot produced for a batch."""

    depot_id: str
    query_id: str
    slot_idx: int
    sku_code: str
    is_masked: bool
    mask_reason: str
    score: float
    click_prob: float

    def canonical_key(self) -> tuple[str, str, int, str]:
        return (self.depot_id, self.query_id, self.slot_idx, self.sku_code)


@dataclass
class BatchAssemblyResult:
    """Deterministic assembly output shared by direct, resumed, interleaved, and concurrent paths."""

    batch_id: str
    bound_norm_version: int
    bound_lock_rev: int
    bound_weights: WeightStateSnapshot
    bound_stats: NormStatsSnapshot | None
    stats: NormStatsSnapshot
    next_weights: WeightStateSnapshot
    shards: tuple[DepotStatShard, ...]
    scored_slots: tuple[ScoredSlot, ...]
    damping_by_depot: dict[str, float]
    outlier_depots: tuple[str, ...]
    item_count: int
    accepted_count: int
    padded_count: int
    result_digest: str
    binding_digest: str


@dataclass(frozen=True)
class DeliveryDecision:
    """Scheduler adjudication for one batch."""

    batch_id: str
    action: str  # "DELIVER" or "WAIT" or "SKIP"
    rank: int
    priority: int
    status: str
    created_at: float
    ready_at: float | None
    missing_depot_ids: tuple[str, ...]
    reason: str
    order_key: tuple[Any, ...]


@dataclass
class BatchDeliveryResult:
    """Outcome of delivering (or replaying delivery of) a batch."""

    batch_id: str
    status: str
    replayed: bool
    delivery_idem_key: str
    ledger_norm_version: int
    ledger_lock_rev: int
    result_digest: str
    binding_digest: str
    committed_shard_ids: tuple[str, ...]
    assembly: BatchAssemblyResult | None = None


@dataclass(frozen=True)
class BatchReconciliationReport:
    """Cross-check of reports, scores, weight bindings, and ledger postings."""

    batch_id: str
    status: str
    expected_depot_ids: tuple[str, ...]
    received_depot_ids: tuple[str, ...]
    missing_depot_ids: tuple[str, ...]
    report_count: int
    submitted_item_count: int
    canonical_key_count: int
    score_row_count: int
    ledger_entry_count: int
    weight_binding_count: int
    delivery_posted: bool
    binding_digest_match: bool
    balanced: bool
    discrepancies: tuple[str, ...]


@dataclass(frozen=True)
class BatchAuditReport:
    """Recomputation proof that delivered scores/weights trace to the batch ledger binding."""

    batch_id: str
    passed: bool
    weight_binding_present: bool
    binding_digest_match: bool
    stored_result_digest: str | None
    recomputed_result_digest: str | None
    result_digest_match: bool
    ledger_norm_version: int | None
    ledger_lock_rev: int | None
    ledger_weights_digest_match: bool
    score_max_abs_diff: float
    checks: dict[str, bool] = field(default_factory=dict)
