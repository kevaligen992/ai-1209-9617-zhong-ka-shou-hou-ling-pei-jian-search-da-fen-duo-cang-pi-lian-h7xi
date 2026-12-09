"""Deterministic end-to-end batch recovery replay and the 2x time/memory budget probe.

The scenario exercises, in one process with real file-backed SQLite and a simulated
process restart:

1. one batch whose depots report in scrambled, chunked, retried order;
2. a crash after three depots are durable and a restart that only uploads the missing depot;
3. exact score/weight parity against a single continuous direct run;
4. idempotent delivery retries with no duplicate ledger postings;
5. weight-binding audit and reconciliation;
6. three concurrent batches with a slow depot and deterministic delivery adjudication;
7. the <=2x elapsed-time and peak-memory budget versus a continuous full-batch run.
"""

from __future__ import annotations

import gc
import json
import random
import tempfile
import time
import tracemalloc
from pathlib import Path
from typing import Any, Sequence

from truckpart_rank_norm.coordinator import RankNormCoordinator

from .contracts import BatchRecoveryConfig
from .service import BatchRecoveryService

BATCH_RECOVERY_REPLAY_COMMAND = "batch-replay"


def _group_by_depot(coord: RankNormCoordinator, items: Sequence[Any]) -> dict[str, tuple[Any, ...]]:
    report = coord.ingest.ingest(list(items))
    return coord.ingest.split_by_depot(report.accepted_records)


def _slot_map_from_assembly(assembly: Any) -> dict[tuple[str, str, int, str], Any]:
    return {slot.canonical_key(): slot for slot in assembly.scored_slots}


def _slot_map_from_score_payload(scored_slots: Sequence[dict[str, Any]]) -> dict[tuple[str, str, int, str], dict[str, Any]]:
    return {
        (s["depot_id"], s["query_id"], int(s["slot_idx"]), s["sku_code"]): s
        for s in scored_slots
    }


def _baseline_continuous_flow(items: Sequence[Any]) -> None:
    """Continuous whole-batch direct run: one coordinator, one commit."""
    coord = RankNormCoordinator(":memory:")
    try:
        coord.commit_batch(
            list(items), expected_lock_rev=1, idempotency_key="perf-direct-continuous"
        )
    finally:
        coord.close()


def measure_recovery_overhead(item_count: int = 480, seed: int = 5511) -> dict[str, Any]:
    """Compare recovery-path time and tracemalloc peak against a continuous full-batch run.

    The probe follows the project's established parity-probe convention (see
    ``sku_parity_probe.measure_memory_linearity``): elapsed time and tracemalloc peak are
    measured in the same traced run for each path, so the two ratios share a methodology.
    The recovery run uses a fresh file-backed WAL database and includes the simulated
    restart, i.e. the full interrupted-resume lifecycle.
    """
    generator_coord = RankNormCoordinator(":memory:")
    try:
        items = generator_coord.probe.generate_synthetic_impressions(
            item_count, seed=seed, norm_version=1
        )
    finally:
        generator_coord.close()

    was_tracing = tracemalloc.is_tracing()
    if not was_tracing:
        tracemalloc.start()
    try:
        baseline_ms, baseline_peak = _traced_best_run(
            lambda: _baseline_continuous_flow(items), repetitions=2
        )

        def _recovery_once() -> None:
            with tempfile.TemporaryDirectory(prefix="batch-perf-") as tmpdir:
                db_path = Path(tmpdir) / "batch_perf.sqlite3"
                _run_full_recovery_probe_flow(items, db_path)

        recovery_ms, recovery_peak = _traced_best_run(_recovery_once, repetitions=2)
    finally:
        if not was_tracing:
            tracemalloc.stop()

    time_ratio = recovery_ms / max(baseline_ms, 1e-9)
    memory_ratio = recovery_peak / max(baseline_peak, 1)
    return {
        "item_count": item_count,
        "baseline_elapsed_ms": round(baseline_ms, 3),
        "recovery_elapsed_ms": round(recovery_ms, 3),
        "time_ratio": round(time_ratio, 4),
        "baseline_peak_bytes": int(baseline_peak),
        "recovery_peak_bytes": int(recovery_peak),
        "memory_ratio": round(memory_ratio, 4),
        "time_within_2x": time_ratio <= 2.0,
        "memory_within_2x": memory_ratio <= 2.0,
    }


def _traced_best_run(fn: Any, repetitions: int = 2) -> tuple[float, int]:
    """Run ``fn`` under tracemalloc repeatedly; return best elapsed ms and max peak bytes."""
    best_ms = float("inf")
    max_peak = 0
    for _ in range(repetitions):
        gc.collect()
        tracemalloc.reset_peak()
        t0 = time.perf_counter()
        fn()
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        _, peak = tracemalloc.get_traced_memory()
        best_ms = min(best_ms, elapsed_ms)
        max_peak = max(max_peak, int(peak))
    return best_ms, max_peak


def _run_full_recovery_probe_flow(items: Sequence[Any], db_path: Path) -> None:
    """Full recovery lifecycle for the perf probe: fresh file DB, reports, crash, resume."""
    svc = BatchRecoveryService(db_path=db_path, config=BatchRecoveryConfig())
    try:
        by_depot = _group_by_depot(svc.coord, items)
        depots = sorted(by_depot)
        bid = "B-PERF-BUDGET"
        svc.create_batch(bid, depot_ids=depots, priority="NORMAL", idempotency_key="perf-create")
        for depot in depots:
            svc.submit_depot_report(
                bid, depot, list(by_depot[depot]), report_id=f"R-{depot}-0"
            )
        svc.close()  # simulated process exit mid-batch
        svc = BatchRecoveryService(db_path=db_path, config=BatchRecoveryConfig())
        svc.resume(bid, deliver=True)
        svc.close()
    finally:
        try:
            svc.close()
        except Exception:
            pass


def run_batch_recovery_replay(
    item_count: int = 240,
    perf_items: int = 480,
    db_path: str | Path | None = None,
) -> dict[str, Any]:
    """Run the full recovery/adjudication story and return a JSON-serializable report."""
    checks: dict[str, bool] = {}
    details: dict[str, Any] = {}
    own_tmpdir: tempfile.TemporaryDirectory[str] | None = None
    if db_path is None:
        own_tmpdir = tempfile.TemporaryDirectory(prefix="batch-recovery-replay-")
        db_path = Path(own_tmpdir.name) / "batch_recovery.sqlite3"
    db_path = Path(db_path)
    db_path.parent.mkdir(parents=True, exist_ok=True)

    bid = "B-RECOVERY-001"
    slow_depot = "CN-SY-04"

    # ------------------------------------------------------------------ scenario 1
    svc = BatchRecoveryService(db_path=db_path)
    try:
        items = svc.coord.probe.generate_synthetic_impressions(item_count, seed=7701, norm_version=1)
        by_depot = _group_by_depot(svc.coord, items)
        depots = sorted(by_depot)
        assert slow_depot in depots
        first_three = [d for d in depots if d != slow_depot]

        svc.create_batch(
            bid,
            depot_ids=depots,
            priority="HIGH",
            idempotency_key="replay-create-001",
            note="crash-recovery-main-batch",
        )

        rng = random.Random(2611)
        submit_order = list(first_three)
        rng.shuffle(submit_order)
        chunk_plan: list[tuple[str, int, list[Any]]] = []
        for depot in submit_order:
            recs = list(by_depot[depot])
            rng.shuffle(recs)
            chunk_size = 11
            chunks = [recs[i : i + chunk_size] for i in range(0, len(recs), chunk_size)]
            chunk_index_order = list(range(len(chunks)))
            rng.shuffle(chunk_index_order)
            for ci in chunk_index_order:
                chunk_plan.append((depot, ci, chunks[ci]))
        rng.shuffle(chunk_plan)

        report_row_counts_before_crash: dict[str, int] = {}
        for depot, ci, chunk in chunk_plan:
            receipt = svc.submit_depot_report(
                bid, depot, chunk, report_id=f"R-{depot}-{ci}", chunk_index=ci
            )
            assert not receipt.replayed
        # Out-of-order duplicate retries of already-accepted chunks must be absorbed.
        retry_target = chunk_plan[0]
        retry_receipt = svc.submit_depot_report(
            bid,
            retry_target[0],
            retry_target[2],
            report_id=f"R-{retry_target[0]}-{retry_target[1]}",
            chunk_index=retry_target[1],
        )
        checks["report_retry_is_idempotent"] = bool(retry_receipt.replayed)
        # Same logical report retried under a fresh idempotency key but same report_id.
        retry_receipt_2 = svc.submit_depot_report(
            bid,
            retry_target[0],
            retry_target[2],
            report_id=f"R-{retry_target[0]}-{retry_target[1]}",
            idempotency_key="client-retry-key-001",
            chunk_index=retry_target[1],
        )
        checks["report_retry_same_result"] = (
            retry_receipt_2.replayed
            and retry_receipt_2.payload_hash == retry_receipt.payload_hash
            and retry_receipt_2.item_count == retry_receipt.item_count
        )
        for depot in first_three:
            report_row_counts_before_crash[depot] = sum(
                1 for r in svc.store.list_reports(bid) if str(r["depot_id"]) == depot
            )

        crashed_state = svc.get_batch(bid)
        checks["crash_point_has_three_depots_durable"] = (
            set(crashed_state.received_depot_ids) == set(first_three)
            and crashed_state.missing_depot_ids == (slow_depot,)
        )
        svc.close()
    finally:
        try:
            svc.close()
        except Exception:
            pass

    # ------------------------------------------------------------- restart + resume
    svc2 = BatchRecoveryService(db_path=db_path)
    try:
        restarted = svc2.get_batch(bid)
        counts_after_restart: dict[str, int] = {
            depot: sum(1 for r in svc2.store.list_reports(bid) if str(r["depot_id"]) == depot)
            for depot in first_three
        }
        checks["restart_reports_still_present"] = (
            set(restarted.received_depot_ids) == set(first_three)
            and counts_after_restart == report_row_counts_before_crash
        )
        checks["resume_does_not_require_reupload"] = (
            restarted.missing_depot_ids == (slow_depot,)
            and counts_after_restart == report_row_counts_before_crash
        )

        resume_pre = svc2.resume(bid, deliver=False)
        checks["resume_reports_only_missing_depot"] = (
            resume_pre.missing_depot_ids == (slow_depot,) and resume_pre.delivery is None
        )

        slow_items = list(by_depot[slow_depot])
        slow_receipt = svc2.submit_depot_report(
            bid, slow_depot, slow_items, report_id=f"R-{slow_depot}-0"
        )
        slow_retry = svc2.submit_depot_report(
            bid, slow_depot, slow_items, report_id=f"R-{slow_depot}-0"
        )
        checks["slow_depot_report_then_retry"] = (
            slow_receipt.ready and not slow_receipt.replayed and slow_retry.replayed
        )

        delivery = svc2.resume(bid, deliver=True).delivery
        assert delivery is not None and delivery.assembly is not None
        assembly = delivery.assembly

        # ------------------------------------------- direct continuous-run reference
        direct_coord = RankNormCoordinator(":memory:")
        try:
            direct_scored = direct_coord.score_batch(list(items))
            direct_commit = direct_coord.commit_batch(
                list(items), expected_lock_rev=1, idempotency_key="direct-full-continuous-run"
            )
        finally:
            direct_coord.close()

        direct_slot_map = _slot_map_from_score_payload(direct_scored["scored_slots"])
        recovered_slot_map = _slot_map_from_assembly(assembly)
        score_max_diff = 0.0
        exact_score_matches = 0
        for key, direct_slot in direct_slot_map.items():
            recovered_slot = recovered_slot_map.get(key)
            if recovered_slot is None:
                score_max_diff = float("inf")
                continue
            score_max_diff = max(
                score_max_diff,
                abs(direct_slot["score"] - recovered_slot.score),
                abs(direct_slot["click_prob"] - recovered_slot.click_prob),
            )
            if direct_slot["score"] == recovered_slot.score and direct_slot["click_prob"] == recovered_slot.click_prob:
                exact_score_matches += 1
        checks["recovered_scores_match_continuous_run"] = (
            score_max_diff <= 1e-11 and exact_score_matches == len(direct_slot_map)
        )
        weight_max_diff = max(
            abs(a - b)
            for a, b in zip(
                direct_scored["_internal_weights"].weights, assembly.next_weights.weights
            )
        )
        checks["recovered_weights_match_continuous_run"] = (
            weight_max_diff <= 1e-11
            and direct_scored["_internal_weights"].state_digest == assembly.next_weights.state_digest
            and direct_scored["_internal_stats"].snapshot_digest == assembly.stats.snapshot_digest
        )
        details["score_max_abs_diff"] = score_max_diff
        details["weight_max_abs_diff"] = weight_max_diff
        details["exact_score_matches"] = exact_score_matches
        details["total_slots"] = len(direct_slot_map)
        details["recovered_weight_digest"] = assembly.next_weights.state_digest
        details["direct_weight_digest"] = direct_scored["_internal_weights"].state_digest

        # Ledger-level equality with the direct commit's posted rule.
        recovery_rule = next(
            r for r in svc2.ledger.list_rule_versions() if r.norm_version == delivery.ledger_norm_version
        )
        ledger_weight_diff = max(
            abs(a - b) for a, b in zip(recovery_rule.weights.weights, direct_commit.rule.weights.weights)
        )
        checks["recovered_ledger_rule_matches_direct_commit"] = ledger_weight_diff <= 1e-11

        # ------------------------------------------- retry / no double posting
        delivery_retry = svc2.deliver_batch(bid)
        checks["delivery_retry_returns_original"] = (
            delivery_retry.replayed
            and delivery_retry.ledger_lock_rev == delivery.ledger_lock_rev
            and delivery_retry.ledger_norm_version == delivery.ledger_norm_version
            and delivery_retry.result_digest == delivery.result_digest
        )
        rule_versions = svc2.ledger.list_rule_versions()
        idem_rows = svc2.ledger.connection.execute(
            "SELECT operation, COUNT(*) AS c FROM idempotency_keys GROUP BY operation"
        ).fetchall()
        idem_counts = {str(r["operation"]): int(r["c"]) for r in idem_rows}
        entry_kinds: dict[str, int] = {}
        for entry in svc2.store.list_ledger_entries(bid):
            entry_kinds[entry.kind] = entry_kinds.get(entry.kind, 0) + 1
        checks["ledger_no_duplicate_rule_versions"] = [r.norm_version for r in rule_versions] == [1, 2]
        checks["ledger_no_duplicate_commit_idempotency"] = idem_counts.get("commit_batch") == 1
        checks["batch_ledger_entries_unique"] = all(
            entry_kinds.get("BATCH_DELIVERY", 0) == 1
            and entry_kinds.get("BATCH_CREATED", 0) == 1
            for _ in [0]
        )
        details["rule_versions"] = [
            {"norm_version": r.norm_version, "lock_rev": r.lock_rev, "note": r.note}
            for r in rule_versions
        ]
        details["global_idempotency_counts"] = idem_counts
        details["batch_ledger_entry_kinds"] = entry_kinds
        details["retry_count"] = svc2.get_batch(bid).retry_count

        audit = svc2.verify_batch_audit(bid)
        checks["weight_binding_auditable_from_batch_ledger"] = audit.passed
        details["audit"] = {
            "passed": audit.passed,
            "binding_digest_match": audit.binding_digest_match,
            "result_digest_match": audit.result_digest_match,
            "ledger_weights_digest_match": audit.ledger_weights_digest_match,
            "score_max_abs_diff": audit.score_max_abs_diff,
            "checks": audit.checks,
        }
        reconciliation = svc2.reconcile(bid)
        checks["batch_reconciliation_balanced"] = reconciliation.balanced
        details["reconciliation"] = {
            "balanced": reconciliation.balanced,
            "discrepancies": list(reconciliation.discrepancies),
            "canonical_key_count": reconciliation.canonical_key_count,
            "score_row_count": reconciliation.score_row_count,
            "ledger_entry_count": reconciliation.ledger_entry_count,
            "weight_binding_count": reconciliation.weight_binding_count,
        }
        svc2.close()
    finally:
        try:
            svc2.close()
        except Exception:
            pass

    # ------------------------------------------------------------------ scenario 2
    sched_dir = Path(tempfile.mkdtemp(prefix="batch-scheduler-"))
    sched_db = sched_dir / "scheduler.sqlite3"
    svc = BatchRecoveryService(db_path=sched_db)
    delivery_order: list[str] = []
    try:
        def _items_for(seed: int, count: int, wanted: Sequence[str]) -> tuple[Any, ...]:
            gen = svc.coord.probe.generate_synthetic_impressions(count, seed=seed, norm_version=1)
            grouped = _group_by_depot(svc.coord, gen)
            picked: list[Any] = []
            for depot in wanted:
                picked.extend(grouped.get(depot, ()))
            return tuple(picked)

        fast_depots = ("CN-JN-01", "CN-WH-02")
        slow_depots = ("CN-JN-01", "CN-CD-03", "CN-SY-04")
        high_depots = ("CN-WH-02", "CN-CD-03")
        fast_items = _items_for(1101, 120, fast_depots)
        slow_items = _items_for(2202, 150, slow_depots)
        high_items = _items_for(3303, 120, high_depots)

        svc.create_batch("B-FAST", depot_ids=list(fast_depots), priority="NORMAL", idempotency_key="sched-fast")
        svc.create_batch("B-SLOW", depot_ids=list(slow_depots), priority="NORMAL", idempotency_key="sched-slow")
        svc.create_batch("B-HIGH", depot_ids=list(high_depots), priority="HIGH", idempotency_key="sched-high")

        for depot in fast_depots:
            depot_recs = [r for r in fast_items if r.depot_id == depot]
            svc.submit_depot_report("B-FAST", depot, depot_recs, report_id=f"R-FAST-{depot}")
        for depot in high_depots:
            depot_recs = [r for r in high_items if r.depot_id == depot]
            svc.submit_depot_report("B-HIGH", depot, depot_recs, report_id=f"R-HIGH-{depot}")
        for depot in slow_depots:
            if depot == "CN-SY-04":
                continue  # the slow warehouse has not reported yet
            depot_recs = [r for r in slow_items if r.depot_id == depot]
            svc.submit_depot_report("B-SLOW", depot, depot_recs, report_id=f"R-SLOW-{depot}")

        concurrent = svc.score_concurrently(["B-FAST", "B-HIGH"], max_workers=2)
        high_bindings = svc.weight_bindings("B-HIGH")
        concurrent_binding = next(
            (b for b in high_bindings if b.phase == "CONCURRENT_SCORE"), None
        )
        checks["concurrent_scoring_uses_recorded_weights"] = (
            concurrent_binding is not None
            and concurrent["B-HIGH"]["binding_digest"] == concurrent_binding.weight_digest
            and concurrent["B-FAST"]["binding_digest"]
            == next(
                b.weight_digest
                for b in svc.weight_bindings("B-FAST")
                if b.phase == "CONCURRENT_SCORE"
            )
        )

        decisions = svc.scheduler.adjudicate()
        deliver_order = [d.batch_id for d in decisions if d.action == "DELIVER"]
        slow_decision = next(d for d in decisions if d.batch_id == "B-SLOW")
        checks["adjudication_ranks_high_priority_first"] = deliver_order == ["B-HIGH", "B-FAST"]
        checks["slow_depot_batch_waits_without_blocking"] = (
            slow_decision.action == "WAIT"
            and slow_decision.missing_depot_ids == ("CN-SY-04",)
            and svc.scheduler.next_deliverable().batch_id == "B-HIGH"
        )

        r_high = svc.scheduler.deliver_next()
        delivery_order.append(r_high.batch_id if r_high else "?")
        r_fast = svc.scheduler.deliver_next()
        delivery_order.append(r_fast.batch_id if r_fast else "?")
        checks["scheduler_delivers_ready_batches_in_order"] = delivery_order == ["B-HIGH", "B-FAST"]

        slow_depot_recs = [r for r in slow_items if r.depot_id == "CN-SY-04"]
        svc.submit_depot_report("B-SLOW", "CN-SY-04", slow_depot_recs, report_id="R-SLOW-CN-SY-04")
        svc.submit_depot_report("B-SLOW", "CN-SY-04", slow_depot_recs, report_id="R-SLOW-CN-SY-04")
        decisions_after = svc.scheduler.adjudicate()
        next_decision = svc.scheduler.next_deliverable()
        checks["slow_batch_becomes_deliverable_after_report"] = (
            next_decision is not None and next_decision.batch_id == "B-SLOW"
            and next_decision.rank == 1
        )
        r_slow = svc.scheduler.deliver_next()
        delivery_order.append(r_slow.batch_id if r_slow else "?")
        checks["full_delivery_sequence_deterministic"] = delivery_order == ["B-HIGH", "B-FAST", "B-SLOW"]

        final_decisions = svc.scheduler.adjudicate()
        checks["adjudication_idempotent_after_delivery"] = all(
            d.action == "SKIP" for d in final_decisions
        )

        audit_results = {bid: svc.verify_batch_audit(bid).passed for bid in delivery_order}
        checks["all_scheduled_batches_audit_pass"] = all(audit_results.values())
        sched_versions = [r.norm_version for r in svc.ledger.list_rule_versions()]
        sched_idem = svc.ledger.connection.execute(
            "SELECT COUNT(*) AS c FROM idempotency_keys WHERE operation='commit_batch'"
        ).fetchone()["c"]
        checks["scheduler_ledger_has_one_version_per_batch"] = sched_versions == [1, 2, 3, 4]
        checks["scheduler_ledger_no_duplicate_commits"] = int(sched_idem) == 3
        details["delivery_order"] = delivery_order
        details["scheduler_audit"] = audit_results
        details["scheduler_decisions_before_slow"] = [
            {"batch_id": d.batch_id, "action": d.action, "rank": d.rank, "reason": d.reason}
            for d in decisions
        ]
    finally:
        svc.close()
        import shutil

        shutil.rmtree(sched_dir, ignore_errors=True)

    # ------------------------------------------------------------------ performance
    perf = measure_recovery_overhead(perf_items)
    checks["performance_time_within_2x"] = bool(perf["time_within_2x"])
    checks["performance_memory_within_2x"] = bool(perf["memory_within_2x"])
    details["performance"] = perf

    if own_tmpdir is not None:
        own_tmpdir.cleanup()

    all_passed = all(bool(v) for v in checks.values())
    return {
        "command": BATCH_RECOVERY_REPLAY_COMMAND,
        "all_batch_recovery_checks_passed": all_passed,
        "checks": checks,
        "details": details,
    }


# Type alias for callers that import the report name from the package.
BatchRecoveryReplayReport = dict[str, Any]
