"""Standard-library ThreadingHTTPServer API for ranking normalization operations."""

from __future__ import annotations

import dataclasses
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

from truckpart_rank_norm.catalog_wal_ckpt import (
    IdempotencyConflictError,
    LedgerError,
    OptimisticLockConflict,
)
from truckpart_rank_norm.batch_recovery import (
    BatchNotFoundError,
    BatchNotReadyError,
    BatchRecoveryError,
    BatchReportConflictError,
    BatchRecoveryService,
    run_batch_recovery_replay,
)
from truckpart_rank_norm.coordinator import RankNormCoordinator
from truckpart_rank_norm.depot_sku_ingest import FutureWindowLeakError, IngestValidationError
from truckpart_rank_norm.stock_skew_fence import StaleVersionError

REGISTERED_ROUTES: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "description": "Service and WAL ledger liveness check"},
    {"method": "GET", "path": "/routes", "description": "List all HTTP API endpoints"},
    {"method": "GET", "path": "/api/v1/ledger/state", "description": "Inspect active rule version and shards"},
    {"method": "GET", "path": "/api/v1/probe/parity", "description": "Run multi-mode parity probe"},
    {"method": "POST", "path": "/api/v1/batches/score", "description": "Score and normalize depot batch"},
    {"method": "POST", "path": "/api/v1/ledger/commit", "description": "Commit batch stats and weights with lock"},
    {"method": "POST", "path": "/api/v1/ledger/rollback", "description": "Roll back active norm rule version"},
    {"method": "POST", "path": "/api/v1/batches/create", "description": "Register a recoverable batch manifest"},
    {"method": "POST", "path": "/api/v1/batches/report", "description": "Submit one idempotent depot report chunk"},
    {"method": "POST", "path": "/api/v1/batches/resume", "description": "Recover a batch after restart and optionally deliver"},
    {"method": "POST", "path": "/api/v1/batches/deliver", "description": "Assemble and idempotently deliver a ready batch"},
    {"method": "POST", "path": "/api/v1/batches/adjudicate", "description": "Rule which ready batch delivers first"},
    {"method": "POST", "path": "/api/v1/batches/score-concurrent", "description": "Score ready batches concurrently with bound weights"},
    {"method": "POST", "path": "/api/v1/batches/replay", "description": "Run the full recovery/adjudication self-check scenario"},
    {"method": "GET", "path": "/api/v1/batches", "description": "List persisted batch runs"},
    {"method": "GET", "path": "/api/v1/batches/{batch_id}", "description": "Inspect one batch run state"},
    {"method": "GET", "path": "/api/v1/batches/{batch_id}/ledger", "description": "Batch ledger entries and weight bindings"},
    {"method": "GET", "path": "/api/v1/batches/{batch_id}/audit", "description": "Recompute and audit batch scores/weights"},
    {"method": "GET", "path": "/api/v1/batches/{batch_id}/reconcile", "description": "Reconcile reports, scores, and ledger postings"},
)


class RankNormHttpRouter:
    """Stateless HTTP route dispatcher delegating to RankNormCoordinator."""

    def __init__(self, coordinator: RankNormCoordinator) -> None:
        self.coordinator = coordinator
        self.batch = BatchRecoveryService(coordinator=coordinator)

    def dispatch(
        self,
        method: str,
        raw_path: str,
        body_bytes: bytes = b"",
    ) -> tuple[int, dict[str, Any]]:
        parsed = urlparse(raw_path)
        path = parsed.path
        query = parse_qs(parsed.query)
        verb = method.upper()

        if verb == "GET" and path == "/healthz":
            state = self.coordinator.ledger_state()
            return 200, {
                "status": "ok",
                "service": "truckpart_rank_norm",
                "journal_mode": state["journal_mode"],
                "active_norm_version": state["active_norm_version"],
                "lock_rev": state["lock_rev"],
            }

        if verb == "GET" and path == "/routes":
            return 200, {"routes": list(REGISTERED_ROUTES)}

        if verb == "GET" and path == "/api/v1/ledger/state":
            return 200, self.coordinator.ledger_state()

        if verb == "GET" and path == "/api/v1/probe/parity":
            raw_items = query.get("items", ["48"])[0]
            try:
                count = max(8, min(500, int(raw_items)))
            except ValueError:
                return 400, {"error": "invalid_items_param", "detail": raw_items}
            active = self.coordinator.ledger.get_active_rule()
            synth = self.coordinator.probe.generate_synthetic_impressions(
                count, norm_version=active.norm_version
            )
            res = self.coordinator.probe.verify_execution_parity(synth)
            return 200, dataclasses.asdict(res)

        if verb == "POST" and path in {
            "/api/v1/batches/score",
            "/api/v1/ledger/commit",
            "/api/v1/ledger/rollback",
        }:
            try:
                payload = json.loads(body_bytes.decode("utf-8") or "{}")
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                return 400, {"error": "invalid_json", "detail": str(exc)}
            if not isinstance(payload, dict):
                return 400, {"error": "invalid_payload", "detail": "JSON body must be an object"}
            return self._handle_post(path, payload)

        if path.startswith("/api/v1/batches"):
            return self._handle_batch_route(verb, path, query, body_bytes)

        return 404, {"error": "not_found", "method": verb, "path": path}

    def _handle_post(self, path: str, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        try:
            if path == "/api/v1/batches/score":
                items = payload.get("items", [])
                if not isinstance(items, list):
                    return 400, {"error": "invalid_items", "detail": "items must be a list"}
                scored = self.coordinator.score_batch(items)
                clean = {k: v for k, v in scored.items() if not k.startswith("_internal_")}
                return 200, clean

            if path == "/api/v1/ledger/commit":
                items = payload.get("items", [])
                expected_rev = int(payload["expected_lock_rev"])
                idem_key = str(payload["idempotency_key"])
                note = str(payload.get("note", "http_commit"))
                res = self.coordinator.commit_batch(
                    items,
                    expected_lock_rev=expected_rev,
                    idempotency_key=idem_key,
                    note=note,
                )
                return 200, {
                    "norm_version": res.rule.norm_version,
                    "new_lock_rev": res.new_lock_rev,
                    "replayed": res.replayed,
                    "committed_shard_ids": list(res.committed_shard_ids),
                }

            if path == "/api/v1/ledger/rollback":
                target_version = int(payload["target_version"])
                expected_rev = int(payload["expected_lock_rev"])
                idem_key = str(payload["idempotency_key"])
                rb = self.coordinator.rollback_version(
                    target_version=target_version,
                    expected_lock_rev=expected_rev,
                    idempotency_key=idem_key,
                )
                return 200, {
                    "restored_version": rb.restored_rule.norm_version,
                    "new_lock_rev": rb.new_lock_rev,
                    "invalidated_versions": list(rb.invalidated_versions),
                    "fenced_shard_ids": list(rb.fenced_shard_ids),
                    "replayed": rb.replayed,
                }
        except (OptimisticLockConflict, IdempotencyConflictError) as exc:
            return 409, {"error": type(exc).__name__, "detail": str(exc)}
        except (FutureWindowLeakError, StaleVersionError, IngestValidationError, LedgerError) as exc:
            return 422, {"error": type(exc).__name__, "detail": str(exc)}
        except (KeyError, TypeError, ValueError) as exc:
            return 400, {"error": "bad_request", "detail": str(exc)}
        return 404, {"error": "not_found", "path": path}

    # ------------------------------------------------------------------ batch recovery

    @staticmethod
    def _delivery_dict(delivery: Any) -> dict[str, Any] | None:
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

    def _batch_error(self, exc: Exception) -> tuple[int, dict[str, Any]]:
        if isinstance(exc, BatchNotFoundError):
            return 404, {"error": "batch_not_found", "detail": str(exc), "batch_id": exc.batch_id}
        if isinstance(exc, (BatchReportConflictError, BatchNotReadyError, OptimisticLockConflict, IdempotencyConflictError)):
            return 409, {"error": type(exc).__name__, "detail": str(exc)}
        if isinstance(exc, (BatchRecoveryError, LedgerError, FutureWindowLeakError, StaleVersionError, IngestValidationError)):
            return 422, {"error": type(exc).__name__, "detail": str(exc)}
        if isinstance(exc, (KeyError, TypeError, ValueError, json.JSONDecodeError)):
            return 400, {"error": "bad_request", "detail": str(exc)}
        raise exc

    def _handle_batch_route(
        self,
        verb: str,
        path: str,
        query: dict[str, list[str]],
        body_bytes: bytes,
    ) -> tuple[int, dict[str, Any]]:
        parts = [segment for segment in path.split("/") if segment]
        # /api/v1/batches[/{batch_id}[/{subresource}]]
        try:
            if verb == "GET":
                if path == "/api/v1/batches":
                    return 200, {"batches": [dataclasses.asdict(b) for b in self.batch.list_batches()]}
                if len(parts) == 4 and parts[0] == "api" and parts[1] == "v1" and parts[2] == "batches":
                    batch_id = parts[3]
                    return 200, dataclasses.asdict(self.batch.get_batch(batch_id))
                if len(parts) == 5:
                    batch_id, sub = parts[3], parts[4]
                    if sub == "ledger":
                        return 200, self.batch.batch_ledger(batch_id)
                    if sub == "audit":
                        return 200, dataclasses.asdict(self.batch.verify_batch_audit(batch_id))
                    if sub == "reconcile":
                        return 200, dataclasses.asdict(self.batch.reconcile(batch_id))
                return 404, {"error": "not_found", "method": verb, "path": path}

            if verb != "POST":
                return 405, {"error": "method_not_allowed", "method": verb, "path": path}

            try:
                payload = json.loads(body_bytes.decode("utf-8") or "{}")
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                return 400, {"error": "invalid_json", "detail": str(exc)}
            if not isinstance(payload, dict):
                return 400, {"error": "invalid_payload", "detail": "JSON body must be an object"}

            if path == "/api/v1/batches/create":
                record = self.batch.create_batch(
                    batch_id=payload.get("batch_id"),
                    depot_ids=payload.get("depot_ids"),
                    priority=payload.get("priority", "NORMAL"),
                    idempotency_key=payload.get("idempotency_key"),
                    note=str(payload.get("note", "http_batch_create")),
                )
                return 200, dataclasses.asdict(record)

            if path == "/api/v1/batches/report":
                receipt = self.batch.submit_depot_report(
                    batch_id=str(payload["batch_id"]),
                    depot_id=str(payload["depot_id"]),
                    items=payload.get("items", []),
                    report_id=payload.get("report_id"),
                    idempotency_key=payload.get("idempotency_key"),
                    chunk_index=int(payload.get("chunk_index", 0)),
                )
                return 200, dataclasses.asdict(receipt)

            if path == "/api/v1/batches/resume":
                report = self.batch.resume(
                    str(payload["batch_id"]), deliver=bool(payload.get("deliver", True))
                )
                return 200, report.to_dict()

            if path == "/api/v1/batches/deliver":
                delivery = self.batch.deliver_batch(
                    str(payload["batch_id"]),
                    idempotency_key=payload.get("idempotency_key"),
                )
                return 200, self._delivery_dict(delivery)

            if path == "/api/v1/batches/adjudicate":
                batch_ids = payload.get("batch_ids")
                decisions = self.batch.scheduler.adjudicate(
                    list(batch_ids) if isinstance(batch_ids, list) else None
                )
                delivered = None
                if bool(payload.get("deliver_next", False)):
                    delivered = self.batch.scheduler.deliver_next(
                        list(batch_ids) if isinstance(batch_ids, list) else None
                    )
                return 200, {
                    "decisions": [dataclasses.asdict(d) for d in decisions],
                    "delivered": self._delivery_dict(delivered),
                }

            if path == "/api/v1/batches/score-concurrent":
                batch_ids = payload.get("batch_ids", [])
                if not isinstance(batch_ids, list) or not batch_ids:
                    return 400, {"error": "invalid_batch_ids", "detail": "batch_ids must be a non-empty list"}
                max_workers = payload.get("max_workers")
                results = self.batch.score_concurrently(
                    [str(b) for b in batch_ids],
                    max_workers=int(max_workers) if max_workers is not None else None,
                )
                return 200, {"results": results}

            if path == "/api/v1/batches/mark-ready":
                record = self.batch.mark_ready(str(payload["batch_id"]))
                return 200, dataclasses.asdict(record)

            if path == "/api/v1/batches/replay":
                report = run_batch_recovery_replay(
                    item_count=int(payload.get("items", 120)),
                    perf_items=int(payload.get("perf_items", 360)),
                )
                return 200, report

            return 404, {"error": "not_found", "method": verb, "path": path}
        except Exception as exc:  # noqa: BLE001 - translate domain errors to HTTP statuses
            return self._batch_error(exc)


def make_http_server(
    host: str,
    port: int,
    coordinator: RankNormCoordinator,
) -> ThreadingHTTPServer:
    """Create a ThreadingHTTPServer bound to the given RankNormCoordinator."""
    router = RankNormHttpRouter(coordinator)

    class _Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            status, body = router.dispatch("GET", self.path, b"")
            self._write_json(status, body)

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0") or 0)
            raw = self.rfile.read(length) if length > 0 else b""
            status, body = router.dispatch("POST", self.path, raw)
            self._write_json(status, body)

        def log_message(self, format: str, *args: object) -> None:
            return

        def _write_json(self, status: int, body: dict[str, Any]) -> None:
            encoded = json.dumps(body, ensure_ascii=False, sort_keys=True).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

    return ThreadingHTTPServer((host, port), _Handler)
