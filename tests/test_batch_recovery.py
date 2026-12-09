"""Tests for batch crash recovery, interleaved idempotent reports, parity, audit, and adjudication."""

from __future__ import annotations

import json
import random
import tempfile
import unittest
from pathlib import Path

from truckpart_rank_norm import BatchRecoveryService
from truckpart_rank_norm.batch_recovery import (
    BatchCheckpointStore,
    BatchNotFoundError,
    BatchNotReadyError,
    BatchReportConflictError,
    measure_recovery_overhead,
    run_batch_recovery_replay,
)
from truckpart_rank_norm.cli import run_batch_recovery
from truckpart_rank_norm.coordinator import RankNormCoordinator
from truckpart_rank_norm.http_api import RankNormHttpRouter


def _group_by_depot(coord: RankNormCoordinator, items) -> dict[str, tuple]:
    report = coord.ingest.ingest(list(items))
    return coord.ingest.split_by_depot(report.accepted_records)


def _scrambled_chunk_reports(svc: BatchRecoveryService, batch_id: str, items, seed: int = 2611):
    """Submit every depot's items as shuffled chunks in shuffled order, plus one retry."""
    by_depot = _group_by_depot(svc.coord, items)
    depots = sorted(by_depot)
    rng = random.Random(seed)
    plan: list[tuple[str, int, list]] = []
    for depot in depots:
        recs = list(by_depot[depot])
        rng.shuffle(recs)
        chunks = [recs[i : i + 9] for i in range(0, len(recs), 9)]
        order = list(range(len(chunks)))
        rng.shuffle(order)
        for ci in order:
            plan.append((depot, ci, chunks[ci]))
    rng.shuffle(plan)
    for depot, ci, chunk in plan:
        svc.submit_depot_report(batch_id, depot, chunk, report_id=f"R-{depot}-{ci}", chunk_index=ci)
    # Duplicate retry of the first chunk, same identity and payload.
    depot, ci, chunk = plan[0]
    receipt = svc.submit_depot_report(
        batch_id, depot, chunk, report_id=f"R-{depot}-{ci}", chunk_index=ci
    )
    return depots, plan, receipt


class TestBatchRecoveryParity(unittest.TestCase):
    def test_interleaved_scrambled_reports_match_continuous_direct_run(self) -> None:
        svc = BatchRecoveryService(":memory:")
        try:
            items = svc.coord.probe.generate_synthetic_impressions(140, seed=4242, norm_version=1)
            depots = sorted(_group_by_depot(svc.coord, items))
            svc.create_batch("B-PARITY", depot_ids=depots, priority="NORMAL")
            _, _, retry = _scrambled_chunk_reports(svc, "B-PARITY", items)
            self.assertTrue(retry.replayed)

            delivery = svc.deliver_batch("B-PARITY")
            self.assertFalse(delivery.replayed)
            assembly = delivery.assembly
            assert assembly is not None

            direct = RankNormCoordinator(":memory:")
            try:
                direct_scored = direct.score_batch(list(items))
            finally:
                direct.close()

            direct_slots = {
                (s["depot_id"], s["query_id"], s["slot_idx"], s["sku_code"]): s
                for s in direct_scored["scored_slots"]
            }
            recovered_slots = {s.canonical_key(): s for s in assembly.scored_slots}
            self.assertEqual(set(direct_slots), set(recovered_slots))
            max_score_diff = 0.0
            for key, ds in direct_slots.items():
                rs = recovered_slots[key]
                self.assertEqual(ds["score"], rs.score)
                self.assertEqual(ds["click_prob"], rs.click_prob)
                max_score_diff = max(max_score_diff, abs(ds["score"] - rs.score))
            self.assertLessEqual(max_score_diff, 1e-11)
            self.assertEqual(
                direct_scored["_internal_weights"].state_digest,
                assembly.next_weights.state_digest,
            )
            self.assertEqual(
                direct_scored["_internal_stats"].snapshot_digest,
                assembly.stats.snapshot_digest,
            )
            weight_diff = max(
                abs(a - b)
                for a, b in zip(
                    direct_scored["_internal_weights"].weights, assembly.next_weights.weights
                )
            )
            self.assertLessEqual(weight_diff, 1e-11)

            audit = svc.verify_batch_audit("B-PARITY")
            self.assertTrue(audit.passed, msg=audit.checks)
            recon = svc.reconcile("B-PARITY")
            self.assertTrue(recon.balanced, msg=recon.discrepancies)
        finally:
            svc.close()

    def test_several_seeds_keep_exact_parity(self) -> None:
        for seed in (11, 77, 303):
            with self.subTest(seed=seed):
                svc = BatchRecoveryService(":memory:")
                try:
                    items = svc.coord.probe.generate_synthetic_impressions(84, seed=seed, norm_version=1)
                    depots = sorted(_group_by_depot(svc.coord, items))
                    svc.create_batch(f"B-SEED-{seed}", depot_ids=depots)
                    _scrambled_chunk_reports(svc, f"B-SEED-{seed}", items, seed=seed)
                    delivery = svc.deliver_batch(f"B-SEED-{seed}")
                    assert delivery.assembly is not None
                    direct = RankNormCoordinator(":memory:")
                    try:
                        direct_scored = direct.score_batch(list(items))
                    finally:
                        direct.close()
                    direct_scores = sorted(s["score"] for s in direct_scored["scored_slots"])
                    rec_scores = sorted(s.score for s in delivery.assembly.scored_slots)
                    self.assertEqual(direct_scores, rec_scores)
                finally:
                    svc.close()


class TestReportIdempotency(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db = Path(self.tmp.name) / "reports.sqlite3"
        self.svc = BatchRecoveryService(db_path=self.db)
        self.items = self.svc.coord.probe.generate_synthetic_impressions(
            28, seed=909, norm_version=1
        )
        self.by_depot = _group_by_depot(self.svc.coord, self.items)
        self.depot = sorted(self.by_depot)[0]
        self.svc.create_batch("B-IDEM", depot_ids=sorted(self.by_depot))

    def tearDown(self) -> None:
        self.svc.close()
        self.tmp.cleanup()

    def test_same_report_retry_replays_without_new_ledger_entry(self) -> None:
        chunk = list(self.by_depot[self.depot])[:7]
        first = self.svc.submit_depot_report(
            "B-IDEM", self.depot, chunk, report_id="R1", idempotency_key="key-1"
        )
        self.assertFalse(first.replayed)
        entries_before = self.svc.store.count_ledger_entries(batch_id="B-IDEM")
        rows_before = len(self.svc.store.list_reports("B-IDEM"))

        second = self.svc.submit_depot_report(
            "B-IDEM", self.depot, chunk, report_id="R1", idempotency_key="key-1"
        )
        self.assertTrue(second.replayed)
        self.assertEqual(second.payload_hash, first.payload_hash)
        self.assertEqual(len(self.svc.store.list_reports("B-IDEM")), rows_before)
        self.assertEqual(self.svc.store.count_ledger_entries(batch_id="B-IDEM"), entries_before)
        self.assertGreaterEqual(self.svc.get_batch("B-IDEM").retry_count, 1)

    def test_same_identity_different_payload_conflicts(self) -> None:
        from dataclasses import replace

        chunk = list(self.by_depot[self.depot])[:7]
        self.svc.submit_depot_report("B-IDEM", self.depot, chunk, report_id="R-CONF")
        # Mutate one record's features while reusing the same report identity.
        mutated = [replace(chunk[0], features=tuple(1.234567 + i for i in range(5)))] + list(chunk[1:])
        with self.assertRaises(BatchReportConflictError):
            self.svc.submit_depot_report("B-IDEM", self.depot, mutated, report_id="R-CONF")

    def test_unknown_batch_and_unknown_depot_rejected(self) -> None:
        with self.assertRaises(BatchNotFoundError):
            self.svc.get_batch("NOPE")
        with self.assertRaises(BatchNotFoundError):
            self.svc.submit_depot_report("NOPE", self.depot, [])
        with self.assertRaises(Exception):
            self.svc.submit_depot_report(
                "B-IDEM", "CN-XX-99", list(self.by_depot[self.depot])[:3], report_id="R-X"
            )

    def test_empty_delivery_blocked_until_all_depots_report(self) -> None:
        receipt = self.svc.submit_depot_report(
            "B-IDEM", self.depot, list(self.by_depot[self.depot]), report_id="R-ONLY"
        )
        self.assertFalse(receipt.ready)
        with self.assertRaises(BatchNotReadyError) as ctx:
            self.svc.deliver_batch("B-IDEM")
        self.assertTrue(ctx.exception.missing_depot_ids)


class TestRestartRecovery(unittest.TestCase):
    def test_restart_preserves_reports_and_only_missing_depot_is_uploaded(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "restart.sqlite3"
            svc = BatchRecoveryService(db_path=db)
            try:
                items = svc.coord.probe.generate_synthetic_impressions(200, seed=2611, norm_version=1)
                by_depot = _group_by_depot(svc.coord, items)
                depots = sorted(by_depot)
                slow = "CN-SY-04"
                first = [d for d in depots if d != slow]
                svc.create_batch("B-RESTART", depot_ids=depots, priority="HIGH")
                for depot in first:
                    svc.submit_depot_report(
                        "B-RESTART", depot, list(by_depot[depot]), report_id=f"R-{depot}"
                    )
                counts_before = {
                    d: sum(1 for r in svc.store.list_reports("B-RESTART") if r["depot_id"] == d)
                    for d in first
                }
                state = svc.get_batch("B-RESTART")
                self.assertEqual(state.missing_depot_ids, (slow,))
            finally:
                svc.close()

            # Simulate process restart: brand-new service/coordinator over the same WAL file.
            svc2 = BatchRecoveryService(db_path=db)
            try:
                restarted = svc2.get_batch("B-RESTART")
                self.assertEqual(set(restarted.received_depot_ids), set(first))
                self.assertEqual(restarted.missing_depot_ids, (slow,))
                counts_after = {
                    d: sum(1 for r in svc2.store.list_reports("B-RESTART") if r["depot_id"] == d)
                    for d in first
                }
                self.assertEqual(counts_after, counts_before)  # reported depots not re-uploaded

                resume_pre = svc2.resume("B-RESTART", deliver=False)
                self.assertIsNone(resume_pre.delivery)
                self.assertEqual(resume_pre.missing_depot_ids, (slow,))

                svc2.submit_depot_report(
                    "B-RESTART", slow, list(by_depot[slow]), report_id=f"R-{slow}"
                )
                delivery = svc2.resume("B-RESTART", deliver=True).delivery
                assert delivery is not None and delivery.assembly is not None

                direct = RankNormCoordinator(":memory:")
                try:
                    direct_scored = direct.score_batch(list(items))
                finally:
                    direct.close()
                self.assertEqual(
                    sorted(s.score for s in delivery.assembly.scored_slots),
                    sorted(s["score"] for s in direct_scored["scored_slots"]),
                )
                self.assertEqual(
                    delivery.assembly.next_weights.state_digest,
                    direct_scored["_internal_weights"].state_digest,
                )

                # Retry delivery after restart returns the same posting.
                retry = svc2.deliver_batch("B-RESTART")
                self.assertTrue(retry.replayed)
                self.assertEqual(retry.ledger_lock_rev, delivery.ledger_lock_rev)
                versions = [r.norm_version for r in svc2.ledger.list_rule_versions()]
                self.assertEqual(versions, [1, 2])
                commit_idem = svc2.ledger.connection.execute(
                    "SELECT COUNT(*) AS c FROM idempotency_keys WHERE operation='commit_batch'"
                ).fetchone()["c"]
                self.assertEqual(int(commit_idem), 1)
                audit = svc2.verify_batch_audit("B-RESTART")
                self.assertTrue(audit.passed, msg=audit.checks)
            finally:
                svc2.close()

    def test_crash_after_ledger_commit_recovers_without_double_posting(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "crash-commit.sqlite3"
            svc = BatchRecoveryService(db_path=db)
            bid = "B-CRASH-COMMIT"
            try:
                items = svc.coord.probe.generate_synthetic_impressions(40, seed=515, norm_version=1)
                depots = sorted(_group_by_depot(svc.coord, items))
                svc.create_batch(bid, depot_ids=depots)
                for depot in depots:
                    svc.submit_depot_report(
                        bid, depot,
                        [r for r in items if r.depot_id == depot],
                        report_id=f"R-{depot}",
                    )

                def _simulated_crash(**kwargs):
                    raise RuntimeError("simulated process crash after WAL commit")

                svc.store.finalize_delivery = _simulated_crash  # type: ignore[method-assign]
                with self.assertRaises(RuntimeError):
                    svc.deliver_batch(bid)
                # The global ledger commit is durable even though local finalize died.
                self.assertEqual(svc.ledger.get_current_lock_rev(), 2)
            finally:
                svc.close()

            svc2 = BatchRecoveryService(db_path=db)
            try:
                recovered = svc2.deliver_batch(bid)
                self.assertTrue(recovered.replayed)
                self.assertEqual(recovered.ledger_norm_version, 2)
                self.assertEqual(recovered.ledger_lock_rev, 2)
                self.assertEqual(svc2.get_batch(bid).status, "DELIVERED")
                versions = [r.norm_version for r in svc2.ledger.list_rule_versions()]
                self.assertEqual(versions, [1, 2])
                key_row = svc2.ledger.get_idempotency_record(f"batch-delivery:{bid}")
                self.assertIsNotNone(key_row)
            finally:
                svc2.close()


class TestSchedulerAdjudication(unittest.TestCase):
    def _build_three_batches(self, svc: BatchRecoveryService) -> None:
        def items_for(seed: int, count: int, wanted):
            gen = svc.coord.probe.generate_synthetic_impressions(count, seed=seed, norm_version=1)
            grouped = _group_by_depot(svc.coord, gen)
            out = []
            for depot in wanted:
                out.extend(grouped.get(depot, ()))
            return tuple(out)

        self.fast_depots = ("CN-JN-01", "CN-WH-02")
        self.slow_depots = ("CN-JN-01", "CN-CD-03", "CN-SY-04")
        self.high_depots = ("CN-WH-02", "CN-CD-03")
        self.fast_items = items_for(1101, 90, self.fast_depots)
        self.slow_items = items_for(2202, 120, self.slow_depots)
        self.high_items = items_for(3303, 90, self.high_depots)

        svc.create_batch("B-FAST", depot_ids=list(self.fast_depots), priority="NORMAL")
        svc.create_batch("B-SLOW", depot_ids=list(self.slow_depots), priority="NORMAL")
        svc.create_batch("B-HIGH", depot_ids=list(self.high_depots), priority="HIGH")
        for depot in self.fast_depots:
            svc.submit_depot_report(
                "B-FAST", depot, [r for r in self.fast_items if r.depot_id == depot],
                report_id=f"R-FAST-{depot}",
            )
        for depot in self.high_depots:
            svc.submit_depot_report(
                "B-HIGH", depot, [r for r in self.high_items if r.depot_id == depot],
                report_id=f"R-HIGH-{depot}",
            )
        for depot in self.slow_depots:
            if depot == "CN-SY-04":
                continue
            svc.submit_depot_report(
                "B-SLOW", depot, [r for r in self.slow_items if r.depot_id == depot],
                report_id=f"R-SLOW-{depot}",
            )

    def test_priority_and_readiness_order_with_slow_depot_nonblocking(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            svc = BatchRecoveryService(db_path=Path(tmp) / "sched.sqlite3")
            try:
                self._build_three_batches(svc)
                concurrent = svc.score_concurrently(["B-FAST", "B-HIGH"], max_workers=2)
                self.assertIn("B-HIGH", concurrent)
                high_binding = next(
                    b for b in svc.weight_bindings("B-HIGH") if b.phase == "CONCURRENT_SCORE"
                )
                self.assertEqual(concurrent["B-HIGH"]["binding_digest"], high_binding.weight_digest)

                decisions = svc.scheduler.adjudicate()
                deliver_order = [d.batch_id for d in decisions if d.action == "DELIVER"]
                self.assertEqual(deliver_order, ["B-HIGH", "B-FAST"])
                slow = next(d for d in decisions if d.batch_id == "B-SLOW")
                self.assertEqual(slow.action, "WAIT")
                self.assertEqual(slow.missing_depot_ids, ("CN-SY-04",))
                self.assertEqual(svc.scheduler.next_deliverable().batch_id, "B-HIGH")

                first = svc.scheduler.deliver_next()
                second = svc.scheduler.deliver_next()
                self.assertEqual(first.batch_id, "B-HIGH")
                self.assertEqual(second.batch_id, "B-FAST")

                slow_recs = [r for r in self.slow_items if r.depot_id == "CN-SY-04"]
                svc.submit_depot_report(
                    "B-SLOW", "CN-SY-04", slow_recs, report_id="R-SLOW-CN-SY-04"
                )
                third = svc.scheduler.deliver_next()
                self.assertEqual(third.batch_id, "B-SLOW")

                final = svc.scheduler.adjudicate()
                self.assertTrue(all(d.action == "SKIP" for d in final))
                for bid in ("B-HIGH", "B-FAST", "B-SLOW"):
                    audit = svc.verify_batch_audit(bid)
                    self.assertTrue(audit.passed, msg=f"{bid}: {audit.checks}")
                versions = [r.norm_version for r in svc.ledger.list_rule_versions()]
                self.assertEqual(versions, [1, 2, 3, 4])
            finally:
                svc.close()

    def test_deterministic_tie_break_by_batch_id(self) -> None:
        svc = BatchRecoveryService(":memory:")
        try:
            items = svc.coord.probe.generate_synthetic_impressions(24, seed=64, norm_version=1)
            depots = sorted(_group_by_depot(svc.coord, items))
            for bid in ("B-ZETA", "B-ALPHA", "B-MID"):
                svc.create_batch(bid, depot_ids=depots, priority="NORMAL")
                for depot in depots:
                    svc.submit_depot_report(
                        bid, depot, [r for r in items if r.depot_id == depot],
                        report_id=f"R-{bid}-{depot}",
                    )
            # Force identical readiness/creation timestamps so the deterministic batch_id
            # tie-break (lexicographic) decides the delivery ranking.
            svc.ledger.connection.execute(
                "UPDATE batch_runs SET created_at = 100.0, updated_at = 100.0, ready_at = 100.0"
            )
            order1 = [d.batch_id for d in svc.adjudicate() if d.action == "DELIVER"]
            order2 = [d.batch_id for d in svc.scheduler.adjudicate() if d.action == "DELIVER"]
            self.assertEqual(order1, order2)
            self.assertEqual(order1, ["B-ALPHA", "B-MID", "B-ZETA"])
            # Without the timestamp flattening, readiness-age FIFO follows completion order.
            svc.ledger.connection.execute(
                "UPDATE batch_runs SET ready_at = CASE batch_id "
                "WHEN 'B-ZETA' THEN 1.0 WHEN 'B-ALPHA' THEN 2.0 ELSE 3.0 END, "
                "created_at = CASE batch_id "
                "WHEN 'B-ZETA' THEN 1.0 WHEN 'B-ALPHA' THEN 2.0 ELSE 3.0 END"
            )
            age_order = [d.batch_id for d in svc.scheduler.adjudicate() if d.action == "DELIVER"]
            self.assertEqual(age_order, ["B-ZETA", "B-ALPHA", "B-MID"])
        finally:
            svc.close()


class TestHttpAndCliSurfaces(unittest.TestCase):
    def test_http_batch_recovery_endpoints(self) -> None:
        coord = RankNormCoordinator(":memory:")
        try:
            router = RankNormHttpRouter(coord)
            items = [
                {"depot_id": "CN-JN-01", "query_id": "Q1", "slot_idx": 0, "sku_code": "WG9725470001",
                 "stock_qty": 12, "is_padding": False, "query_ts": 1759999000, "clicked": 1,
                 "features": [0.92, 10.0, 0.85, 3.2, 6.1], "norm_version": 1},
                {"depot_id": "CN-WH-02", "query_id": "Q2", "slot_idx": 0, "sku_code": "PAD_SLOT",
                 "stock_qty": 0, "is_padding": True, "query_ts": 1759999001, "clicked": 0,
                 "features": [0.0, 0.0, 0.0, 0.0, 0.0], "norm_version": 1},
            ]
            st, body = router.dispatch(
                "POST", "/api/v1/batches/create",
                json.dumps({"batch_id": "B-HTTP", "depot_ids": ["CN-JN-01", "CN-WH-02"]}).encode(),
            )
            self.assertEqual(st, 200, body)
            for depot, chunk in (("CN-JN-01", items[:1]), ("CN-WH-02", items[1:])):
                st, body = router.dispatch(
                    "POST", "/api/v1/batches/report",
                    json.dumps({"batch_id": "B-HTTP", "depot_id": depot, "items": chunk,
                                "report_id": f"R-{depot}"}).encode(),
                )
                self.assertEqual(st, 200, body)
            st, body = router.dispatch(
                "POST", "/api/v1/batches/deliver",
                json.dumps({"batch_id": "B-HTTP"}).encode(),
            )
            self.assertEqual(st, 200, body)
            self.assertEqual(body["ledger_norm_version"], 2)
            st, audit = router.dispatch("GET", "/api/v1/batches/B-HTTP/audit")
            self.assertEqual(st, 200)
            self.assertTrue(audit["passed"], audit["checks"])
            st, missing = router.dispatch("GET", "/api/v1/batches/B-NOPE")
            self.assertEqual(st, 404)
            self.assertEqual(missing["error"], "batch_not_found")
            st, routes = router.dispatch("GET", "/routes")
            self.assertEqual(st, 200)
            self.assertGreaterEqual(len(routes["routes"]), 12)
        finally:
            coord.close()

    def test_cli_batch_replay_all_checks_pass(self) -> None:
        report = run_batch_recovery(items=96, perf_items=360)
        self.assertTrue(report["all_batch_recovery_checks_passed"], msg=json.dumps(report["checks"], ensure_ascii=False))
        self.assertTrue(report["checks"]["recovered_scores_match_continuous_run"])
        self.assertTrue(report["checks"]["ledger_no_duplicate_commit_idempotency"])

    def test_cli_parser_accepts_aliases(self) -> None:
        from truckpart_rank_norm.cli import build_parser

        for command in ("batch-replay", "batch-recovery", "recovery-replay", "batch-resume"):
            args = build_parser().parse_args([command, "--items", "32", "--perf-items", "120"])
            self.assertEqual(args.items, 32)


class TestPerformanceBudget(unittest.TestCase):
    def test_recovery_time_and_memory_within_two_x_of_continuous_batch(self) -> None:
        perf = measure_recovery_overhead(item_count=480)
        self.assertLessEqual(
            perf["time_ratio"], 2.0,
            msg=f"time ratio {perf['time_ratio']}: {perf}",
        )
        self.assertLessEqual(
            perf["memory_ratio"], 2.0,
            msg=f"memory ratio {perf['memory_ratio']}: {perf}",
        )
        self.assertTrue(perf["time_within_2x"])
        self.assertTrue(perf["memory_within_2x"])


class TestPackageAliases(unittest.TestCase):
    def test_alias_packages_export_same_service(self) -> None:
        import truckpart_rank_norm.batch_delivery as batch_delivery
        import truckpart_rank_norm.batch_resume as batch_resume
        import truckpart_rank_norm.batch_orchestrator as batch_orchestrator
        import truckpart_rank_norm.batch_checkpoint as batch_checkpoint

        self.assertIs(batch_delivery.BatchRecoveryService, BatchRecoveryService)
        self.assertIs(batch_resume.BatchRecoveryService, BatchRecoveryService)
        self.assertIs(batch_orchestrator.BatchOrchestrator, BatchRecoveryService)
        self.assertIs(batch_checkpoint.BatchCheckpointStore, BatchCheckpointStore)
        import truckpart_rank_norm.batch_delivery.service as aliased_service
        self.assertIs(aliased_service.BatchRecoveryService, BatchRecoveryService)

    def test_replay_entrypoint_function(self) -> None:
        report = run_batch_recovery_replay(item_count=40, perf_items=360)
        self.assertIn("all_batch_recovery_checks_passed", report)
        self.assertTrue(report["all_batch_recovery_checks_passed"])


if __name__ == "__main__":
    unittest.main()
