"""Batch recovery orchestration: durable depot reports, exact reassembly, idempotent delivery.

The central invariant: a batch assembled from persisted, interleaved, retried depot reports
produces byte-for-byte the same statistics, weights, and rounded ranking scores as feeding
the complete item set to :class:`RankNormCoordinator.score_batch` in one continuous run.

Every batch delivery binds the current ledger rule (weights + stats base) into a durable
``batch_weight_bindings`` record before scoring; the delivered result can therefore be
recomputed and audited from the batch ledger after restart or after later batches advance
the global rule chain.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Mapping, Sequence

from truckpart_rank_norm.catalog_wal_ckpt import (
    IdempotencyConflictError,
    LedgerError,
    OptimisticLockConflict,
    CatalogWalCkptService,
)
from truckpart_rank_norm.coordinator import RankNormCoordinator, load_defaults
from truckpart_rank_norm.depot_sku_ingest import (
    DepotSearchImpression,
    DepotSkuIngestService,
    IngestBatchConfig,
)
from truckpart_rank_norm.depot_sku_ingest.service import canonicalize_depot_id
from truckpart_rank_norm.oem_pad_masker import OemPadMaskerService
from truckpart_rank_norm.rank_weight_accum import RankWeightAccumService
from truckpart_rank_norm.rank_weight_accum.contracts import WeightStateSnapshot
from truckpart_rank_norm.spare_norm_reducer import SpareNormReducerService
from truckpart_rank_norm.spare_norm_reducer.contracts import NormStatsSnapshot
from truckpart_rank_norm.stock_skew_fence import StockSkewFenceService

from .contracts import (
    BATCH_DELIVERED,
    BATCH_OPEN,
    BATCH_READY,
    BATCH_RECEIVING,
    BIND_PHASE_CONCURRENT_SCORE,
    BIND_PHASE_DELIVERY,
    BIND_PHASE_REBASE,
    ENTRY_BATCH_CREATED,
    ENTRY_BATCH_DELIVERY,
    ENTRY_REPORT_RECEIVED,
    ENTRY_WEIGHT_BINDING,
    BatchAssemblyResult,
    BatchAuditReport,
    BatchDeliveryError,
    BatchDeliveryResult,
    BatchLedgerEntry,
    BatchNotFoundError,
    BatchNotReadyError,
    BatchRecoveryConfig,
    BatchRecoveryError,
    BatchReconciliationReport,
    BatchReportConflictError,
    BatchRunRecord,
    DepotReportReceipt,
    ScoredSlot,
    WeightBindingRecord,
    normalize_priority,
)
from .scheduler import BatchDeliveryScheduler
from .store import BatchCheckpointStore, row_to_batch_record


# ---------------------------------------------------------------------------
# Serialization helpers
# ---------------------------------------------------------------------------


def record_to_dict(record: DepotSearchImpression) -> dict[str, Any]:
    return dataclasses.asdict(record)


def record_from_dict(data: Mapping[str, Any]) -> DepotSearchImpression:
    return DepotSearchImpression(
        depot_id=str(data["depot_id"]),
        query_id=str(data["query_id"]),
        slot_idx=int(data["slot_idx"]),
        sku_code=str(data["sku_code"]),
        stock_qty=int(data["stock_qty"]),
        is_padding=bool(data["is_padding"]),
        query_ts=int(data["query_ts"]),
        clicked=int(data["clicked"]),
        features=tuple(float(v) for v in data["features"]),
        norm_version=int(data.get("norm_version", 1)),
        oem_brand=str(data.get("oem_brand", "GENERIC")),
    )


def hash_canonical_records(records: Sequence[DepotSearchImpression]) -> str:
    canonical = [
        dataclasses.asdict(rec)
        for rec in sorted(records, key=lambda r: r.canonical_key())
    ]
    payload = json.dumps(canonical, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def stats_from_json(raw: Mapping[str, Any]) -> NormStatsSnapshot:
    return NormStatsSnapshot(
        norm_version=int(raw["norm_version"]),
        valid_count=int(raw["valid_count"]),
        padded_count=int(raw["padded_count"]),
        means=tuple(float(x) for x in raw["means"]),
        variances=tuple(float(x) for x in raw["variances"]),
        raw_variances=tuple(float(x) for x in raw["raw_variances"]),
        anchor=tuple(str(x) for x in raw["anchor"]),
        sum_delta=tuple(str(x) for x in raw["sum_delta"]),
        sum_sq_delta=tuple(str(x) for x in raw["sum_sq_delta"]),
        applied_shard_ids=tuple(str(x) for x in raw.get("applied_shard_ids", ())),
        snapshot_digest=str(raw.get("snapshot_digest", "")),
    )


def weights_from_json(raw: Mapping[str, Any]) -> WeightStateSnapshot:
    return WeightStateSnapshot(
        norm_version=int(raw["norm_version"]),
        step_index=int(raw["step_index"]),
        weights=tuple(float(x) for x in raw["weights"]),
        last_learning_rate=float(raw.get("last_learning_rate", 0.05)),
        last_grad_norm=float(raw.get("last_grad_norm", 0.0)),
        last_mean_loss=float(raw.get("last_mean_loss", 0.0)),
        cumulative_active_samples=int(raw.get("cumulative_active_samples", 0)),
        state_digest=str(raw.get("state_digest", "")),
    )


class _BoundRule:
    """Minimal rule entry shape consumed by the deterministic pipeline."""

    def __init__(self, norm_version: int, lock_rev: int, stats: NormStatsSnapshot, weights: WeightStateSnapshot) -> None:
        self.norm_version = norm_version
        self.lock_rev = lock_rev
        self.stats = stats
        self.weights = weights


def compute_result_digest(
    stats: NormStatsSnapshot,
    next_weights: WeightStateSnapshot,
    shards: Sequence[Any],
    slots: Sequence[ScoredSlot],
) -> str:
    payload = {
        "stats": dataclasses.asdict(stats),
        "weights": dataclasses.asdict(next_weights),
        "shards": [dataclasses.asdict(s) for s in sorted(shards, key=lambda s: s.shard_id)],
        "scores": [
            [s.depot_id, s.query_id, s.slot_idx, s.sku_code, s.score, s.click_prob]
            for s in sorted(slots, key=lambda s: s.canonical_key())
        ],
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def execute_batch_pipeline(
    records: Sequence[DepotSearchImpression],
    bound_rule: _BoundRule | Any,
    *,
    ingest: DepotSkuIngestService,
    masker: OemPadMaskerService,
    reducer: SpareNormReducerService,
    accum: RankWeightAccumService,
    fence: StockSkewFenceService,
) -> BatchAssemblyResult:
    """Run the exact score_batch computation against an explicit bound rule.

    This is the single numerical path used by direct runs, resumed runs, interleaved
    report assembly, and concurrent scoring. It is order-independent thanks to canonical
    key sorting and exact decimal reduction.
    """
    version = int(bound_rule.norm_version)
    stamped = [dataclasses.replace(rec, norm_version=version) for rec in records]

    ingest_report = ingest.ingest(stamped)
    skew_decision = fence.evaluate_skew(ingest_report.accepted_records, enforce_version_fence=True)
    by_depot = ingest.split_by_depot(ingest_report.accepted_records)
    digest_tag = ingest_report.slices[0].slice_digest if ingest_report.slices else "empty"

    shards = [
        reducer.build_shard(
            f"v{version}-{depot_id}-{digest_tag}",
            depot_id,
            masker.mask_and_scale_batch(recs).records,
            norm_version=version,
        )
        for depot_id, recs in by_depot.items()
    ]
    base_stats = bound_rule.stats if bound_rule.stats.valid_count > 0 else None
    merged_stats = reducer.merge_shards(shards, base=base_stats, norm_version=version)

    deltas = []
    scored_slots: list[ScoredSlot] = []
    for depot_id, recs in by_depot.items():
        scaled = masker.mask_and_scale_batch(
            recs, means=merged_stats.means, variances=merged_stats.variances
        )
        damp = skew_decision.damping_by_depot.get(depot_id, 1.0)
        deltas.append(
            accum.accumulate_shard_delta(
                f"delta-{depot_id}", depot_id, scaled.records, bound_rule.weights, depot_damping=damp
            )
        )
        for rec in scaled.records:
            raw_score = accum.score_record(bound_rule.weights.weights, rec)
            prob = 0.0 if rec.is_masked else masker.stabilized_sigmoid(raw_score)
            scored_slots.append(
                ScoredSlot(
                    depot_id=rec.depot_id,
                    query_id=rec.query_id,
                    slot_idx=rec.slot_idx,
                    sku_code=rec.sku_code,
                    is_masked=rec.is_masked,
                    mask_reason=rec.mask_reason,
                    score=round(raw_score, 8),
                    click_prob=round(prob, 8),
                )
            )

    updated_weights = accum.apply_gradient_step(bound_rule.weights, deltas)
    result_digest = compute_result_digest(merged_stats, updated_weights, shards, scored_slots)
    # Canonical fingerprint of the exact weights the ranking used, tagged with the bound
    # rule version (the ledger's committed snapshot may carry a pre-stamp digest tag).
    binding_digest = RankWeightAccumService._digest_weights(
        version, int(bound_rule.weights.step_index), tuple(bound_rule.weights.weights)
    )
    return BatchAssemblyResult(
        batch_id="",
        bound_norm_version=version,
        bound_lock_rev=int(bound_rule.lock_rev),
        bound_weights=bound_rule.weights,
        bound_stats=bound_rule.stats if isinstance(bound_rule.stats, NormStatsSnapshot) else None,
        stats=merged_stats,
        next_weights=updated_weights,
        shards=tuple(shards),
        scored_slots=tuple(scored_slots),
        damping_by_depot=dict(skew_decision.damping_by_depot),
        outlier_depots=tuple(skew_decision.outlier_depots),
        item_count=len(ingest_report.accepted_records),
        accepted_count=merged_stats.valid_count,
        padded_count=merged_stats.padded_count,
        result_digest=result_digest,
        binding_digest=binding_digest,
    )


class BatchResumeReport:
    """Outcome of restart recovery for one batch."""

    def __init__(
        self,
        batch: BatchRunRecord,
        missing_depot_ids: tuple[str, ...],
        ready: bool,
        delivery: BatchDeliveryResult | None,
    ) -> None:
        self.batch = batch
        self.missing_depot_ids = missing_depot_ids
        self.ready = ready
        self.delivery = delivery

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch": dataclasses.asdict(self.batch),
            "missing_depot_ids": list(self.missing_depot_ids),
            "ready": self.ready,
            "delivery": self._delivery_dict(self.delivery),
        }

    @staticmethod
    def _delivery_dict(delivery: BatchDeliveryResult | None) -> dict[str, Any] | None:
        if delivery is None:
            return None
        return {
            "batch_id": delivery.batch_id,
            "status": delivery.status,
            "replayed": delivery.replayed,
            "delivery_idem_key": delivery.delivery_idem_key,
            "ledger_norm_version": delivery.ledger_norm_version,
            "ledger_lock_rev": delivery.ledger_lock_rev,
            "result_digest": delivery.result_digest,
            "binding_digest": delivery.binding_digest,
            "committed_shard_ids": list(delivery.committed_shard_ids),
        }


class BatchRecoveryService:
    """Durable batch recovery, idempotent depot reporting, and delivery adjudication facade."""

    def __init__(
        self,
        db_path: str | Any | None = None,
        coordinator: RankNormCoordinator | None = None,
        config: BatchRecoveryConfig | None = None,
    ) -> None:
        self.config = config or BatchRecoveryConfig()
        self.config.validate()
        self._lock = threading.RLock()
        self._owns_coordinator = coordinator is None
        if coordinator is not None:
            self.coord = coordinator
        else:
            self.coord = RankNormCoordinator(db_path=db_path if db_path is not None else ":memory:")
        self.ledger: CatalogWalCkptService = self.coord.ledger
        self.store = BatchCheckpointStore(self.ledger.connection)
        self.scheduler = BatchDeliveryScheduler(self)
        self._name = "batch_recovery"

    # ------------------------------------------------------------------ lifecycle

    def close(self) -> None:
        if self._owns_coordinator:
            self.coord.close()

    def __enter__(self) -> "BatchRecoveryService":
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self.close()

    # ------------------------------------------------------------------ batch CRUD

    def create_batch(
        self,
        batch_id: str | None = None,
        depot_ids: Sequence[str] | None = None,
        priority: str | int | None = None,
        idempotency_key: str | None = None,
        note: str = "batch_create",
    ) -> BatchRunRecord:
        """Register a batch manifest. Creating the same batch_id is idempotent."""
        with self._lock:
            expected = tuple(sorted({str(d).strip().upper().replace("_", "-") for d in (depot_ids or ()) if str(d).strip()}))
            priority_rank = normalize_priority(priority)
            client_idem = idempotency_key or ""
            resolved_id = batch_id or (
                f"B-{hashlib.sha256(client_idem.encode('utf-8')).hexdigest()[:12]}"
                if client_idem
                else f"B-{uuid.uuid4().hex[:12]}"
            )
            request_hash = hashlib.sha256(
                json.dumps(
                    {"depot_ids": list(expected), "priority": priority_rank, "note": note},
                    sort_keys=True,
                    separators=(",", ":"),
                ).encode("utf-8")
            ).hexdigest()
            idem_key = client_idem or f"batch-create:{resolved_id}"

            existing_row = self.store.get_batch_row(resolved_id)
            if existing_row is not None:
                existing = row_to_batch_record(existing_row)
                if existing.request_hash != request_hash and existing.idempotency_key != idem_key:
                    raise BatchRecoveryError(
                        f"batch_id {resolved_id!r} already exists with a different manifest"
                    )
                return dataclasses.replace(existing, replayed=True)

            status = BATCH_RECEIVING if expected else BATCH_OPEN
            inserted = self.store.insert_batch_run(
                batch_id=resolved_id,
                idempotency_key=idem_key,
                request_hash=request_hash,
                status=status,
                priority=priority_rank,
                expected_depot_ids=expected,
                note=note,
            )
            if not inserted:  # raced with another creator
                return self.get_batch(resolved_id)
            self.store.insert_ledger_entry(
                batch_id=resolved_id,
                kind=ENTRY_BATCH_CREATED,
                idempotency_key=f"batch-create-entry:{resolved_id}",
                payload_hash=request_hash,
                summary={"depot_ids": list(expected), "priority": priority_rank, "note": note},
            )
            return self.get_batch(resolved_id)

    def get_batch(self, batch_id: str) -> BatchRunRecord:
        row = self.store.get_batch_row(batch_id)
        if row is None:
            raise BatchNotFoundError(batch_id)
        return row_to_batch_record(row)

    def list_batches(self, status: str | None = None) -> tuple[BatchRunRecord, ...]:
        return tuple(row_to_batch_record(r) for r in self.store.list_batch_rows(status))

    def list_reports(self, batch_id: str) -> tuple[DepotReportReceipt, ...]:
        record = self.get_batch(batch_id)
        receipts: list[DepotReportReceipt] = []
        for row in self.store.list_reports(batch_id):
            receipts.append(
                DepotReportReceipt(
                    batch_id=batch_id,
                    depot_id=str(row["depot_id"]),
                    report_id=str(row["report_id"]),
                    idempotency_key=str(row["idempotency_key"]),
                    payload_hash=str(row["payload_hash"]),
                    chunk_index=int(row["chunk_index"]),
                    item_count=int(row["item_count"]),
                    canonical_key_count=int(row["canonical_key_count"]),
                    replayed=False,
                    received_at=float(row["received_at"]),
                    batch_status=record.status,
                    received_depot_ids=record.received_depot_ids,
                    missing_depot_ids=record.missing_depot_ids,
                    ready=record.is_ready,
                )
            )
        return tuple(receipts)

    def batch_ledger(self, batch_id: str) -> dict[str, Any]:
        self.get_batch(batch_id)
        return {
            "entries": [dataclasses.asdict(e) for e in self.store.list_ledger_entries(batch_id)],
            "weight_bindings": [
                dataclasses.asdict(b) for b in self.store.list_weight_bindings(batch_id)
            ],
            "score_rows": [dict(r) for r in self.store.list_score_rows(batch_id)],
        }

    def weight_bindings(self, batch_id: str) -> tuple[WeightBindingRecord, ...]:
        self.get_batch(batch_id)
        return self.store.list_weight_bindings(batch_id)

    def mark_ready(self, batch_id: str) -> BatchRunRecord:
        """Mark a manifest-less batch as ready for delivery."""
        with self._lock:
            self.get_batch(batch_id)
            self.store.mark_batch_ready(batch_id)
            return self.get_batch(batch_id)

    # ------------------------------------------------------------------ reports

    def submit_depot_report(
        self,
        batch_id: str,
        depot_id: str,
        items: Sequence[DepotSearchImpression | Mapping[str, Any]],
        report_id: str | None = None,
        idempotency_key: str | None = None,
        chunk_index: int = 0,
    ) -> DepotReportReceipt:
        """Persist one depot report chunk idempotently.

        Retrying the same ``report_id`` (or idempotency key) with the same canonical
        payload returns the original receipt and never appends another ledger entry.
        """
        with self._lock:
            batch = self.get_batch(batch_id)
            depot = canonicalize_depot_id(depot_id)
            expected = set(batch.expected_depot_ids)
            if expected and depot not in expected:
                raise BatchRecoveryError(
                    f"depot {depot!r} is not part of batch {batch_id!r} manifest {sorted(expected)}"
                )

            coerced = [self.coord.ingest.coerce_record(item) for item in items]
            key_count = len({rec.canonical_key() for rec in coerced})
            # One canonical serialization serves both the idempotency hash and the durable
            # payload (the pipeline re-sorts canonically anyway, so stored order is irrelevant).
            canonical_payload = [
                record_to_dict(rec) for rec in sorted(coerced, key=lambda r: r.canonical_key())
            ]
            payload_json = json.dumps(
                canonical_payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
            )
            payload_hash = hashlib.sha256(payload_json.encode("utf-8")).hexdigest()
            rid = report_id or f"R:{batch_id}:{depot}:{int(chunk_index)}"
            request_idem = idempotency_key or f"depot-report:{rid}"

            existing = self.store.get_report(rid)
            if existing is None and idempotency_key:
                existing = self.store.get_report_by_idem(idempotency_key)

            if existing is not None:
                if str(existing["payload_hash"]) != payload_hash:
                    raise BatchReportConflictError(rid)
                self.store.increment_retry_count(batch_id)
                current = self.get_batch(batch_id)
                return DepotReportReceipt(
                    batch_id=batch_id,
                    depot_id=str(existing["depot_id"]),
                    report_id=str(existing["report_id"]),
                    idempotency_key=str(existing["idempotency_key"]),
                    payload_hash=str(existing["payload_hash"]),
                    chunk_index=int(existing["chunk_index"]),
                    item_count=int(existing["item_count"]),
                    canonical_key_count=int(existing["canonical_key_count"]),
                    replayed=True,
                    received_at=float(existing["received_at"]),
                    batch_status=current.status,
                    received_depot_ids=current.received_depot_ids,
                    missing_depot_ids=current.missing_depot_ids,
                    ready=current.is_ready,
                )

            inserted = self.store.insert_report(
                report_id=rid,
                idempotency_key=request_idem,
                batch_id=batch_id,
                depot_id=depot,
                chunk_index=int(chunk_index),
                payload_hash=payload_hash,
                item_count=len(coerced),
                canonical_key_count=key_count,
                payload_json=payload_json,
            )
            if not inserted:  # pragma: no cover - concurrent duplicate insertion
                row = self.store.get_report(rid) or self.store.get_report_by_idem(request_idem)
                if row is not None and str(row["payload_hash"]) != payload_hash:
                    raise BatchReportConflictError(str(row["report_id"]))
                self.store.increment_retry_count(batch_id)
                current = self.get_batch(batch_id)
                return DepotReportReceipt(
                    batch_id=batch_id,
                    depot_id=str(row["depot_id"]),
                    report_id=str(row["report_id"]),
                    idempotency_key=str(row["idempotency_key"]),
                    payload_hash=str(row["payload_hash"]),
                    chunk_index=int(row["chunk_index"]),
                    item_count=int(row["item_count"]),
                    canonical_key_count=int(row["canonical_key_count"]),
                    replayed=True,
                    received_at=float(row["received_at"]),
                    batch_status=current.status,
                    received_depot_ids=current.received_depot_ids,
                    missing_depot_ids=current.missing_depot_ids,
                    ready=current.is_ready,
                )

            self.store.insert_ledger_entry(
                batch_id=batch_id,
                kind=ENTRY_REPORT_RECEIVED,
                idempotency_key=f"report-entry:{rid}",
                payload_hash=payload_hash,
                summary={
                    "depot_id": depot,
                    "report_id": rid,
                    "chunk_index": int(chunk_index),
                    "item_count": len(coerced),
                    "canonical_key_count": key_count,
                },
            )

            rows = self.store.list_reports(batch_id)
            received = tuple(sorted({str(r["depot_id"]) for r in rows}))
            report_count = len(rows)
            submitted = sum(int(r["item_count"]) for r in rows)
            expected_set = set(batch.expected_depot_ids)
            now = time.time()
            if expected_set and expected_set.issubset(set(received)):
                status = BATCH_READY
                ready_at = now if batch.ready_at is None else batch.ready_at
            else:
                status = BATCH_RECEIVING if batch.status != BATCH_OPEN else BATCH_OPEN
                ready_at = batch.ready_at
            self.store.update_batch_progress(
                batch_id,
                status=status,
                received_depot_ids=received,
                report_count=report_count,
                submitted_item_count=submitted,
                ready_at=ready_at,
                now=now,
            )
            current = self.get_batch(batch_id)
            return DepotReportReceipt(
                batch_id=batch_id,
                depot_id=depot,
                report_id=rid,
                idempotency_key=request_idem,
                payload_hash=payload_hash,
                chunk_index=int(chunk_index),
                item_count=len(coerced),
                canonical_key_count=key_count,
                replayed=False,
                received_at=now,
                batch_status=current.status,
                received_depot_ids=current.received_depot_ids,
                missing_depot_ids=current.missing_depot_ids,
                ready=current.is_ready,
            )

    # ------------------------------------------------------------------ assembly

    def _load_records(self, batch_id: str) -> list[DepotSearchImpression]:
        records: list[DepotSearchImpression] = []
        for payload in self.store.load_report_payloads(batch_id):
            records.extend(record_from_dict(item) for item in payload)
        return records

    def _bound_rule_from_ledger(self):
        return self.ledger.get_active_rule()

    def _record_binding(
        self,
        batch_id: str,
        rule: Any,
        phase: str,
    ) -> WeightBindingRecord:
        canonical_digest = RankWeightAccumService._digest_weights(
            int(rule.norm_version),
            int(rule.weights.step_index),
            tuple(rule.weights.weights),
        )
        weights_dict = dataclasses.asdict(rule.weights)
        weights_dict["state_digest"] = canonical_digest
        bundle = {
            "norm_version": int(rule.norm_version),
            "lock_rev": int(rule.lock_rev),
            "stats": dataclasses.asdict(rule.stats),
            "weights": weights_dict,
        }
        binding_json = json.dumps(bundle, sort_keys=True, separators=(",", ":"))
        binding = self.store.insert_weight_binding(
            batch_id=batch_id,
            phase=phase,
            norm_version=int(rule.norm_version),
            lock_rev=int(rule.lock_rev),
            weight_digest=canonical_digest,
            weights=rule.weights.weights,
            stats_valid_count=int(rule.stats.valid_count),
            binding_json=binding_json,
        )
        self.store.insert_ledger_entry(
            batch_id=batch_id,
            kind=ENTRY_WEIGHT_BINDING,
            idempotency_key=f"binding-entry:{batch_id}:{binding.binding_id}",
            payload_hash=canonical_digest,
            summary={
                "phase": phase,
                "norm_version": int(rule.norm_version),
                "lock_rev": int(rule.lock_rev),
                "weight_digest": canonical_digest,
            },
        )
        return binding

    def _compute_with_coord_services(
        self, batch_id: str, records: Sequence[DepotSearchImpression], bound_rule: Any
    ) -> BatchAssemblyResult:
        result = execute_batch_pipeline(
            records,
            bound_rule,
            ingest=self.coord.ingest,
            masker=self.coord.masker,
            reducer=self.coord.reducer,
            accum=self.coord.accum,
            fence=self.coord.fence,
        )
        return dataclasses.replace(result, batch_id=batch_id)

    def assemble_batch(
        self,
        batch_id: str,
        phase: str = BIND_PHASE_DELIVERY,
        record_binding: bool = True,
    ) -> BatchAssemblyResult:
        """Reassemble a batch from durable reports against the current ledger rule."""
        with self._lock:
            self.get_batch(batch_id)
            records = self._load_records(batch_id)
            if not records:
                raise BatchRecoveryError(f"batch {batch_id!r} has no report items to assemble")
            bound_rule = self._bound_rule_from_ledger()
            if record_binding:
                self._record_binding(batch_id, bound_rule, phase)
            assembly = self._compute_with_coord_services(batch_id, records, bound_rule)
            return assembly

    def _worker_bundle(self, version: int) -> tuple[Any, ...]:
        cfg = load_defaults()
        cutoff = self.coord.ingest.config.window_cutoff_ts
        return (
            DepotSkuIngestService(
                IngestBatchConfig(
                    window_cutoff_ts=cutoff,
                    micro_batch_size=self.coord.ingest.config.micro_batch_size,
                    future_policy="reject",
                )
            ),
            OemPadMaskerService(self.coord.masker.config),
            SpareNormReducerService(self.coord.reducer.config),
            RankWeightAccumService(self.coord.accum.config),
            StockSkewFenceService(self.coord.fence.config, active_norm_version=version),
        )

    def score_concurrently(
        self,
        batch_ids: Sequence[str],
        max_workers: int | None = None,
    ) -> dict[str, dict[str, Any]]:
        """Score ready batches in a thread pool, each binding its own ledger weight snapshot.

        Bindings are persisted to the batch ledger before the parallel CPU phase so the
        weights used by every concurrent score are independently auditable.
        """
        workers = max_workers or self.config.concurrent_workers
        plans: list[tuple[str, list[DepotSearchImpression], Any, tuple[Any, ...]]] = []
        with self._lock:
            for batch_id in batch_ids:
                record = self.get_batch(batch_id)
                if record.missing_depot_ids:
                    raise BatchNotReadyError(batch_id, record.missing_depot_ids)
                records = self._load_records(batch_id)
                bound_rule = self._bound_rule_from_ledger()
                self._record_binding(batch_id, bound_rule, BIND_PHASE_CONCURRENT_SCORE)
                bundle = self._worker_bundle(int(bound_rule.norm_version))
                plans.append((batch_id, records, bound_rule, bundle))

        def _run(plan: tuple[str, list[DepotSearchImpression], Any, tuple[Any, ...]]) -> BatchAssemblyResult:
            batch_id, records, bound_rule, (ingest, masker, reducer, accum, fence) = plan
            result = execute_batch_pipeline(
                records,
                bound_rule,
                ingest=ingest,
                masker=masker,
                reducer=reducer,
                accum=accum,
                fence=fence,
            )
            return dataclasses.replace(result, batch_id=batch_id)

        results: dict[str, BatchAssemblyResult] = {}
        if workers <= 1 or len(plans) == 1:
            for plan in plans:
                results[plan[0]] = _run(plan)
        else:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                future_map = {pool.submit(_run, plan): plan[0] for plan in plans}
                for future in future_map:
                    batch_id = future_map[future]
                    results[batch_id] = future.result()

        summary: dict[str, dict[str, Any]] = {}
        for batch_id, assembly in results.items():
            summary[batch_id] = {
                "result_digest": assembly.result_digest,
                "binding_digest": assembly.binding_digest,
                "bound_norm_version": assembly.bound_norm_version,
                "bound_lock_rev": assembly.bound_lock_rev,
                "item_count": assembly.item_count,
                "accepted_count": assembly.accepted_count,
                "padded_count": assembly.padded_count,
                "scored_slot_count": len(assembly.scored_slots),
                "outlier_depots": list(assembly.outlier_depots),
                "damping_by_depot": dict(assembly.damping_by_depot),
                "weights": list(assembly.next_weights.weights),
            }
        return summary

    # ------------------------------------------------------------------ delivery

    def _delivery_result_from_row(
        self, record: BatchRunRecord, *, replayed: bool
    ) -> BatchDeliveryResult:
        return BatchDeliveryResult(
            batch_id=record.batch_id,
            status=BATCH_DELIVERED,
            replayed=replayed,
            delivery_idem_key=record.delivery_idem_key or f"batch-delivery:{record.batch_id}",
            ledger_norm_version=record.ledger_norm_version or 0,
            ledger_lock_rev=record.ledger_lock_rev or 0,
            result_digest=record.result_digest or "",
            binding_digest=record.bound_digest or "",
            committed_shard_ids=record.delivery_shard_ids,
            assembly=None,
        )

    def deliver_batch(
        self,
        batch_id: str,
        idempotency_key: str | None = None,
    ) -> BatchDeliveryResult:
        """Assemble and atomically post a batch to the WAL ledger, idempotently."""
        with self._lock:
            record = self.get_batch(batch_id)
            delivery_idem = idempotency_key or record.delivery_idem_key or f"batch-delivery:{batch_id}"

            # Crash-recovery fast path: the global ledger commit may already be durable.
            idem_record = self.ledger.get_idempotency_record(delivery_idem)
            if idem_record is not None and idem_record["operation"] == "commit_batch":
                data = json.loads(idem_record["response_json"])
                ledger_version = int(data["norm_version"])
                ledger_rev = int(data["new_lock_rev"])
                shard_ids = tuple(str(s) for s in data.get("committed_shard_ids", ()))
                self.store.mark_delivered_from_ledger(
                    batch_id=batch_id,
                    delivery_idem_key=delivery_idem,
                    ledger_norm_version=ledger_version,
                    ledger_lock_rev=ledger_rev,
                    delivery_shard_ids=shard_ids,
                    result_digest=None,
                )
                self.store.insert_ledger_entry(
                    batch_id=batch_id,
                    kind=ENTRY_BATCH_DELIVERY,
                    idempotency_key=f"batch-delivery-ledger:{batch_id}",
                    payload_hash=idem_record["payload_hash"],
                    summary={
                        "ledger_norm_version": ledger_version,
                        "ledger_lock_rev": ledger_rev,
                        "recovered_from_ledger_idem": True,
                    },
                )
                recovered = self.get_batch(batch_id)
                return self._delivery_result_from_row(recovered, replayed=True)

            if record.status == BATCH_DELIVERED:
                return self._delivery_result_from_row(record, replayed=True)

            if record.missing_depot_ids:
                raise BatchNotReadyError(batch_id, record.missing_depot_ids)

            assembly = self.assemble_batch(batch_id, phase=BIND_PHASE_DELIVERY)
            attempts = 0
            commit_result = None
            while True:
                try:
                    commit_result = self.ledger.commit_batch_update(
                        expected_lock_rev=assembly.bound_lock_rev,
                        idempotency_key=delivery_idem,
                        stats_snapshot=assembly.stats,
                        weight_snapshot=assembly.next_weights,
                        shards=assembly.shards,
                        note=f"batch_delivery:{batch_id}",
                        fence=self.coord.fence,
                        payload_hash_override=assembly.result_digest,
                    )
                    break
                except (OptimisticLockConflict, LedgerError) as exc:
                    attempts += 1
                    if attempts > self.config.delivery_max_rebase_attempts:
                        raise BatchDeliveryError(
                            f"batch {batch_id!r} could not be delivered after {attempts} rebases: {exc}"
                        ) from exc
                    assembly = self.assemble_batch(batch_id, phase=BIND_PHASE_REBASE)

            assert commit_result is not None
            binding_bundle = {
                "norm_version": assembly.bound_norm_version,
                "lock_rev": assembly.bound_lock_rev,
                "stats": dataclasses.asdict(assembly.bound_stats) if assembly.bound_stats else None,
                "weights": dataclasses.asdict(assembly.bound_weights),
            }
            binding_json = json.dumps(binding_bundle, sort_keys=True, separators=(",", ":"))
            # Per-slot scores are persisted as batch_score_rows (the audit source of truth);
            # the in-memory assembly is returned to the caller and need not be serialized again.
            score_rows: list[tuple[Any, ...]] = []
            if self.config.persist_score_rows:
                for slot in assembly.scored_slots:
                    ckey = "|".join(
                        [slot.depot_id, slot.query_id, str(slot.slot_idx), slot.sku_code]
                    )
                    score_rows.append(
                        (
                            batch_id,
                            ckey,
                            slot.depot_id,
                            slot.query_id,
                            slot.slot_idx,
                            slot.sku_code,
                            0 if slot.is_masked else 1,
                            slot.mask_reason,
                            slot.score,
                            slot.click_prob,
                        )
                    )
            delivery_entry = BatchLedgerEntry(
                entry_id=0,
                batch_id=batch_id,
                kind=ENTRY_BATCH_DELIVERY,
                idempotency_key=f"batch-delivery-ledger:{batch_id}",
                payload_hash=assembly.result_digest,
                summary={
                    "delivery_idem_key": delivery_idem,
                    "ledger_norm_version": commit_result.rule.norm_version,
                    "ledger_lock_rev": commit_result.new_lock_rev,
                    "replayed": bool(commit_result.replayed),
                    "committed_shard_ids": list(commit_result.committed_shard_ids),
                },
                created_at=time.time(),
            )
            self.store.finalize_delivery(
                batch_id=batch_id,
                status=BATCH_DELIVERED,
                bound_norm_version=assembly.bound_norm_version,
                bound_lock_rev=assembly.bound_lock_rev,
                bound_digest=assembly.binding_digest,
                result_digest=assembly.result_digest,
                delivery_idem_key=delivery_idem,
                ledger_norm_version=commit_result.rule.norm_version,
                ledger_lock_rev=commit_result.new_lock_rev,
                delivery_shard_ids=commit_result.committed_shard_ids,
                binding_json=binding_json,
                assembly_json=None,
                score_rows=score_rows,
                delivery_entry=delivery_entry,
            )
            return BatchDeliveryResult(
                batch_id=batch_id,
                status=BATCH_DELIVERED,
                replayed=bool(commit_result.replayed),
                delivery_idem_key=delivery_idem,
                ledger_norm_version=commit_result.rule.norm_version,
                ledger_lock_rev=commit_result.new_lock_rev,
                result_digest=assembly.result_digest,
                binding_digest=assembly.binding_digest,
                committed_shard_ids=tuple(commit_result.committed_shard_ids),
                assembly=assembly,
            )

    def resume(self, batch_id: str, deliver: bool = True) -> BatchResumeReport:
        """Recover after restart: surface persisted progress and optionally complete delivery."""
        record = self.get_batch(batch_id)
        missing = record.missing_depot_ids
        delivery: BatchDeliveryResult | None = None
        if deliver and (not missing or record.status == BATCH_DELIVERED):
            delivery = self.deliver_batch(batch_id)
        refreshed = self.get_batch(batch_id)
        return BatchResumeReport(
            batch=refreshed,
            missing_depot_ids=refreshed.missing_depot_ids,
            ready=refreshed.is_ready,
            delivery=delivery,
        )

    # ------------------------------------------------------------------ audit / reconcile

    def _choose_delivery_binding(self, batch_id: str) -> WeightBindingRecord | None:
        bindings = self.store.list_weight_bindings(batch_id)
        if not bindings:
            return None
        for binding in reversed(bindings):
            if binding.phase in (BIND_PHASE_DELIVERY, BIND_PHASE_REBASE):
                return binding
        return bindings[-1]

    def verify_batch_audit(self, batch_id: str) -> BatchAuditReport:
        """Recompute the batch from persisted reports and its ledger binding and compare all digests."""
        with self._lock:
            record = self.get_batch(batch_id)
            binding = self._choose_delivery_binding(batch_id)
            checks: dict[str, bool] = {}
            if binding is None:
                return BatchAuditReport(
                    batch_id=batch_id,
                    passed=False,
                    weight_binding_present=False,
                    binding_digest_match=False,
                    stored_result_digest=record.result_digest,
                    recomputed_result_digest=None,
                    result_digest_match=False,
                    ledger_norm_version=record.ledger_norm_version,
                    ledger_lock_rev=record.ledger_lock_rev,
                    ledger_weights_digest_match=False,
                    score_max_abs_diff=0.0,
                    checks={"binding_present": False},
                )

            bundle = json.loads(binding.binding_json)
            bound_stats = stats_from_json(bundle["stats"]) if bundle.get("stats") else None
            bound_weights = weights_from_json(bundle["weights"])
            bound_rule = _BoundRule(
                norm_version=int(bundle["norm_version"]),
                lock_rev=int(bundle["lock_rev"]),
                stats=bound_stats or self.coord.reducer.empty_snapshot(int(bundle["norm_version"])),
                weights=bound_weights,
            )
            recomputed_wdigest = RankWeightAccumService._digest_weights(
                bound_weights.norm_version, bound_weights.step_index, bound_weights.weights
            )
            binding_digest_match = (
                recomputed_wdigest == binding.weight_digest == bound_weights.state_digest
            )
            checks["binding_digest_match"] = binding_digest_match

            records = self._load_records(batch_id)
            # Recompute against the *stored* binding with a fence pinned to that binding
            # version: the shared coordinator fence may already have advanced to later
            # batches, but the audited scores must reproduce the batch's own ledger binding.
            pinned_fence = StockSkewFenceService(
                self.coord.fence.config, active_norm_version=int(bound_rule.norm_version)
            )
            recomputed = execute_batch_pipeline(
                records,
                bound_rule,
                ingest=self.coord.ingest,
                masker=self.coord.masker,
                reducer=self.coord.reducer,
                accum=self.coord.accum,
                fence=pinned_fence,
            )
            assembly = dataclasses.replace(recomputed, batch_id=batch_id)
            recomputed_digest = assembly.result_digest
            result_digest_match = recomputed_digest == record.result_digest
            checks["result_digest_match"] = result_digest_match

            score_max_diff = 0.0
            stored_score_map: dict[tuple[str, str, int, str], tuple[float, float]] = {}
            for row in self.store.list_score_rows(batch_id):
                stored_score_map[
                    (str(row["depot_id"]), str(row["query_id"]), int(row["slot_idx"]), str(row["sku_code"]))
                ] = (float(row["score"]), float(row["click_prob"]))
            if not stored_score_map:
                # Back-compat / crash-window fallback: a serialized assembly bundle if present.
                assembly_raw = self.store.get_batch_row(batch_id)["assembly_json"]
                if assembly_raw:
                    stored = json.loads(str(assembly_raw))
                    for s in stored.get("scored_slots", []):
                        stored_score_map[
                            (s["depot_id"], s["query_id"], int(s["slot_idx"]), s["sku_code"])
                        ] = (float(s["score"]), float(s["click_prob"]))
            for slot in assembly.scored_slots:
                old = stored_score_map.get(slot.canonical_key())
                if old is None:
                    score_max_diff = max(score_max_diff, float("inf"))
                    continue
                score_max_diff = max(
                    score_max_diff,
                    abs(slot.score - old[0]),
                    abs(slot.click_prob - old[1]),
                )
            checks["score_values_match"] = score_max_diff <= self.config.parity_tolerance

            ledger_weights_match = False
            ledger_rule = None
            if record.ledger_norm_version is not None:
                for rule in self.ledger.list_rule_versions():
                    if rule.norm_version == record.ledger_norm_version:
                        ledger_rule = rule
                        break
                if ledger_rule is not None:
                    w_diff = max(
                        abs(a - b)
                        for a, b in zip(ledger_rule.weights.weights, assembly.next_weights.weights)
                    )
                    s_diff = max(
                        abs(a - b)
                        for a, b in zip(ledger_rule.stats.means, assembly.stats.means)
                    )
                    ledger_weights_match = w_diff <= self.config.parity_tolerance and s_diff <= self.config.parity_tolerance
            checks["ledger_rule_matches"] = ledger_weights_match

            passed = bool(
                binding_digest_match
                and result_digest_match
                and checks["score_values_match"]
                and ledger_weights_match
                and record.status == BATCH_DELIVERED
            )
            return BatchAuditReport(
                batch_id=batch_id,
                passed=passed,
                weight_binding_present=True,
                binding_digest_match=binding_digest_match,
                stored_result_digest=record.result_digest,
                recomputed_result_digest=recomputed_digest,
                result_digest_match=result_digest_match,
                ledger_norm_version=record.ledger_norm_version,
                ledger_lock_rev=record.ledger_lock_rev,
                ledger_weights_digest_match=ledger_weights_match,
                score_max_abs_diff=score_max_diff,
                checks=checks,
            )

    def reconcile(self, batch_id: str) -> BatchReconciliationReport:
        """Cross-check report keys, score rows, bindings, and ledger postings."""
        with self._lock:
            record = self.get_batch(batch_id)
            rows = self.store.list_reports(batch_id)
            canonical_keys: set[tuple[str, str, int, str]] = set()
            for payload in self.store.load_report_payloads(batch_id):
                for item in payload:
                    rec = record_from_dict(item)
                    canonical_keys.add(rec.canonical_key())
            score_count = self.store.count_score_rows(batch_id) if self.config.persist_score_rows else 0
            entry_count = self.store.count_ledger_entries(batch_id=batch_id)
            binding_count = len(self.store.list_weight_bindings(batch_id))
            delivery_posted = (
                record.status == BATCH_DELIVERED and record.ledger_norm_version is not None
            )
            discrepancies: list[str] = []
            if record.missing_depot_ids:
                discrepancies.append(f"missing_depots:{','.join(record.missing_depot_ids)}")
            if len(rows) != record.report_count:
                discrepancies.append("report_count_mismatch")
            if self.config.persist_score_rows and delivery_posted and score_count != len(canonical_keys):
                discrepancies.append(
                    f"score_rows_{score_count}_!=_canonical_keys_{len(canonical_keys)}"
                )
            delivery_entries = self.store.list_ledger_entries(batch_id)
            if delivery_posted and not any(e.kind == ENTRY_BATCH_DELIVERY for e in delivery_entries):
                discrepancies.append("missing_batch_delivery_ledger_entry")
            binding_ok = False
            chosen = self._choose_delivery_binding(batch_id)
            if chosen is not None:
                bundle = json.loads(chosen.binding_json)
                bw = weights_from_json(bundle["weights"])
                binding_ok = (
                    RankWeightAccumService._digest_weights(bw.norm_version, bw.step_index, bw.weights)
                    == chosen.weight_digest
                    == bw.state_digest
                )
            if delivery_posted and binding_count == 0:
                discrepancies.append("missing_weight_binding")
            return BatchReconciliationReport(
                batch_id=batch_id,
                status=record.status,
                expected_depot_ids=record.expected_depot_ids,
                received_depot_ids=record.received_depot_ids,
                missing_depot_ids=record.missing_depot_ids,
                report_count=len(rows),
                submitted_item_count=record.submitted_item_count,
                canonical_key_count=len(canonical_keys),
                score_row_count=score_count,
                ledger_entry_count=entry_count,
                weight_binding_count=binding_count,
                delivery_posted=delivery_posted,
                binding_digest_match=binding_ok,
                balanced=not discrepancies,
                discrepancies=tuple(discrepancies),
            )

    # ------------------------------------------------------------ API aliases

    def resume_batch(self, batch_id: str, deliver: bool = True) -> BatchResumeReport:
        """Alias for :meth:`resume`."""
        return self.resume(batch_id, deliver=deliver)

    def recover(self, batch_id: str, deliver: bool = True) -> BatchResumeReport:
        """Restart-recovery entry point (alias for :meth:`resume`)."""
        return self.resume(batch_id, deliver=deliver)

    def submit_report(self, *args: Any, **kwargs: Any) -> DepotReportReceipt:
        """Alias for :meth:`submit_depot_report`."""
        return self.submit_depot_report(*args, **kwargs)

    def register_batch(self, *args: Any, **kwargs: Any) -> BatchRunRecord:
        """Alias for :meth:`create_batch`."""
        return self.create_batch(*args, **kwargs)

    def adjudicate(self, batch_ids: Sequence[str] | None = None) -> tuple[DeliveryDecision, ...]:
        """Delegate to :class:`BatchDeliveryScheduler.adjudicate`."""
        return self.scheduler.adjudicate(batch_ids)

    def deliver_next(
        self,
        batch_ids: Sequence[str] | None = None,
        idempotency_key: str | None = None,
    ) -> BatchDeliveryResult | None:
        """Adjudicate and deliver the highest-ranked ready batch."""
        return self.scheduler.deliver_next(batch_ids, idempotency_key=idempotency_key)

    def audit_batch(self, batch_id: str) -> BatchAuditReport:
        """Alias for :meth:`verify_batch_audit`."""
        return self.verify_batch_audit(batch_id)

    def reconcile_batch(self, batch_id: str) -> BatchReconciliationReport:
        """Alias for :meth:`reconcile`."""
        return self.reconcile(batch_id)

    # Short verb aliases.
    deliver = deliver_batch
    recover_batch = resume
    upload_depot_report = submit_depot_report


# Module-level class aliases for callers importing specific names from the service module.
BatchRecoveryCoordinator = BatchRecoveryService
BatchOrchestrator = BatchRecoveryService
BatchDeliveryOrchestrator = BatchRecoveryService
BatchRecoveryEngine = BatchRecoveryService
