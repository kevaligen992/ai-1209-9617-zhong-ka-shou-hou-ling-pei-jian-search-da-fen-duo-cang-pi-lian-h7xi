"""Batch crash recovery, idempotent depot reporting, and delivery adjudication.

Public entry points:

- :class:`BatchRecoveryService` — durable batch/report checkpointing, exact reassembly,
  idempotent WAL delivery, weight-binding audit, and reconciliation.
- :class:`BatchDeliveryScheduler` — deterministic "which batch delivers first" ruling.
- :func:`run_batch_recovery_replay` — end-to-end fault/recovery scenario with self-checks
  and the <=2x time/memory performance gate.
"""

from __future__ import annotations

from .contracts import (
    BATCH_DELIVERED,
    BATCH_FAILED,
    BATCH_OPEN,
    BATCH_READY,
    BATCH_RECEIVING,
    BATCH_STATUSES,
    BIND_PHASE_ADMISSION,
    BIND_PHASE_CONCURRENT_SCORE,
    BIND_PHASE_DELIVERY,
    BIND_PHASE_REBASE,
    ENTRY_BATCH_CREATED,
    ENTRY_BATCH_DELIVERY,
    ENTRY_REPORT_RECEIVED,
    ENTRY_WEIGHT_BINDING,
    PRIORITY_HIGH,
    PRIORITY_LOW,
    PRIORITY_NORMAL,
    BatchAssemblyResult,
    BatchAuditReport,
    BatchDeliveryError,
    BatchDeliveryResult,
    BatchLedgerEntry,
    BatchNotReadyError,
    BatchRecoveryConfig,
    BatchRecoveryError,
    BatchNotFoundError,
    BatchReconciliationReport,
    BatchReportConflictError,
    BatchRunRecord,
    DepotReportReceipt,
    DeliveryDecision,
    ScoredSlot,
    WeightBindingRecord,
    normalize_priority,
    priority_label,
)
from .scheduler import BatchDeliveryScheduler, DeliveryScheduler
from .service import (
    BatchRecoveryService,
    BatchRecoveryCoordinator,
    BatchOrchestrator,
    BatchDeliveryOrchestrator,
    BatchRecoveryEngine,
    BatchResumeReport,
    compute_result_digest,
    execute_batch_pipeline,
    hash_canonical_records,
    record_from_dict,
    record_to_dict,
)
from .store import BatchCheckpointStore
from .replay import (
    BatchRecoveryReplayReport,
    measure_recovery_overhead,
    run_batch_recovery_replay,
)

# Convenience aliases for callers that prefer orchestrator/engine naming.
BatchRecoveryCoordinator = BatchRecoveryService
BatchOrchestrator = BatchRecoveryService
BatchDeliveryOrchestrator = BatchRecoveryService
BatchRecoveryEngine = BatchRecoveryService
BatchCheckpointService = BatchCheckpointStore

__all__ = [
    # core services
    "BatchRecoveryService",
    "BatchRecoveryCoordinator",
    "BatchOrchestrator",
    "BatchDeliveryOrchestrator",
    "BatchRecoveryEngine",
    "BatchDeliveryScheduler",
    "DeliveryScheduler",
    "BatchCheckpointStore",
    "BatchCheckpointService",
    "BatchResumeReport",
    "BatchRecoveryCoordinator",
    "BatchOrchestrator",
    "BatchDeliveryOrchestrator",
    "BatchRecoveryEngine",
    # scenario / perf
    "run_batch_recovery_replay",
    "measure_recovery_overhead",
    "BatchRecoveryReplayReport",
    # contracts / records
    "BatchRecoveryConfig",
    "BatchRunRecord",
    "DepotReportReceipt",
    "BatchLedgerEntry",
    "WeightBindingRecord",
    "ScoredSlot",
    "BatchAssemblyResult",
    "BatchDeliveryResult",
    "DeliveryDecision",
    "BatchReconciliationReport",
    "BatchAuditReport",
    # errors
    "BatchRecoveryError",
    "BatchNotFoundError",
    "BatchReportConflictError",
    "BatchNotReadyError",
    "BatchDeliveryError",
    # vocabulary
    "BATCH_OPEN",
    "BATCH_RECEIVING",
    "BATCH_READY",
    "BATCH_DELIVERED",
    "BATCH_FAILED",
    "BATCH_STATUSES",
    "PRIORITY_HIGH",
    "PRIORITY_NORMAL",
    "PRIORITY_LOW",
    "ENTRY_BATCH_CREATED",
    "ENTRY_REPORT_RECEIVED",
    "ENTRY_WEIGHT_BINDING",
    "ENTRY_BATCH_DELIVERY",
    "BIND_PHASE_ADMISSION",
    "BIND_PHASE_CONCURRENT_SCORE",
    "BIND_PHASE_DELIVERY",
    "BIND_PHASE_REBASE",
    "normalize_priority",
    "priority_label",
    # helpers
    "execute_batch_pipeline",
    "compute_result_digest",
    "hash_canonical_records",
    "record_to_dict",
    "record_from_dict",
]
