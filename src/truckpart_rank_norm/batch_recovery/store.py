"""Durable SQLite checkpoint store for batch runs, depot reports, and the batch ledger.

The store reuses the coordinator's WAL connection so batch checkpoints and the rule
ledger live in the same database file (and the same in-memory connection in tests).
Every write is an explicit ``BEGIN IMMEDIATE`` transaction; report and ledger-entry
identities are unique, which makes retries idempotent and keeps the 台账 free of doubles.
"""

from __future__ import annotations

import json
import sqlite3
import time
from typing import Any, Sequence

from .contracts import (
    BatchLedgerEntry,
    BatchRunRecord,
    WeightBindingRecord,
)

_SCHEMA = """
CREATE TABLE IF NOT EXISTS batch_runs (
    batch_id TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    priority INTEGER NOT NULL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    expected_depot_ids_json TEXT NOT NULL,
    received_depot_ids_json TEXT NOT NULL,
    report_count INTEGER NOT NULL DEFAULT 0,
    submitted_item_count INTEGER NOT NULL DEFAULT 0,
    retry_count INTEGER NOT NULL DEFAULT 0,
    ready_at REAL,
    delivered_at REAL,
    bound_norm_version INTEGER,
    bound_lock_rev INTEGER,
    bound_digest TEXT,
    result_digest TEXT,
    delivery_idem_key TEXT,
    ledger_norm_version INTEGER,
    ledger_lock_rev INTEGER,
    delivery_shard_ids_json TEXT NOT NULL DEFAULT '[]',
    note TEXT NOT NULL DEFAULT '',
    binding_json TEXT,
    assembly_json TEXT
);
CREATE TABLE IF NOT EXISTS batch_depot_reports (
    report_id TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    batch_id TEXT NOT NULL,
    depot_id TEXT NOT NULL,
    chunk_index INTEGER NOT NULL DEFAULT 0,
    payload_hash TEXT NOT NULL,
    item_count INTEGER NOT NULL,
    canonical_key_count INTEGER NOT NULL,
    payload_json TEXT NOT NULL,
    received_at REAL NOT NULL,
    FOREIGN KEY (batch_id) REFERENCES batch_runs(batch_id)
);
CREATE INDEX IF NOT EXISTS idx_batch_reports_batch ON batch_depot_reports(batch_id, depot_id, chunk_index);
CREATE TABLE IF NOT EXISTS batch_ledger_entries (
    entry_id INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    idempotency_key TEXT NOT NULL UNIQUE,
    payload_hash TEXT NOT NULL DEFAULT '',
    summary_json TEXT NOT NULL DEFAULT '{}',
    created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_batch_ledger_batch ON batch_ledger_entries(batch_id, entry_id);
CREATE TABLE IF NOT EXISTS batch_weight_bindings (
    binding_id INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id TEXT NOT NULL,
    phase TEXT NOT NULL,
    norm_version INTEGER NOT NULL,
    lock_rev INTEGER NOT NULL,
    weight_digest TEXT NOT NULL,
    weights_json TEXT NOT NULL,
    stats_valid_count INTEGER NOT NULL DEFAULT 0,
    binding_json TEXT NOT NULL,
    created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_batch_bindings_batch ON batch_weight_bindings(batch_id, binding_id);
CREATE TABLE IF NOT EXISTS batch_score_rows (
    batch_id TEXT NOT NULL,
    canonical_key TEXT NOT NULL,
    depot_id TEXT NOT NULL,
    query_id TEXT NOT NULL,
    slot_idx INTEGER NOT NULL,
    sku_code TEXT NOT NULL,
    is_masked INTEGER NOT NULL,
    mask_reason TEXT NOT NULL,
    score REAL NOT NULL,
    click_prob REAL NOT NULL,
    PRIMARY KEY (batch_id, canonical_key)
) WITHOUT ROWID;
"""


def _loads_tuple(raw: str) -> tuple[str, ...]:
    return tuple(str(v) for v in json.loads(raw or "[]"))


def row_to_batch_record(row: sqlite3.Row) -> BatchRunRecord:
    return BatchRunRecord(
        batch_id=str(row["batch_id"]),
        idempotency_key=str(row["idempotency_key"]),
        request_hash=str(row["request_hash"]),
        status=str(row["status"]),
        priority=int(row["priority"]),
        created_at=float(row["created_at"]),
        updated_at=float(row["updated_at"]),
        expected_depot_ids=_loads_tuple(str(row["expected_depot_ids_json"])),
        received_depot_ids=_loads_tuple(str(row["received_depot_ids_json"])),
        report_count=int(row["report_count"]),
        submitted_item_count=int(row["submitted_item_count"]),
        retry_count=int(row["retry_count"]),
        ready_at=row["ready_at"] if row["ready_at"] is None else float(row["ready_at"]),
        delivered_at=row["delivered_at"] if row["delivered_at"] is None else float(row["delivered_at"]),
        bound_norm_version=row["bound_norm_version"]
        if row["bound_norm_version"] is None
        else int(row["bound_norm_version"]),
        bound_lock_rev=row["bound_lock_rev"] if row["bound_lock_rev"] is None else int(row["bound_lock_rev"]),
        bound_digest=row["bound_digest"],
        result_digest=row["result_digest"],
        delivery_idem_key=row["delivery_idem_key"],
        ledger_norm_version=row["ledger_norm_version"]
        if row["ledger_norm_version"] is None
        else int(row["ledger_norm_version"]),
        ledger_lock_rev=row["ledger_lock_rev"] if row["ledger_lock_rev"] is None else int(row["ledger_lock_rev"]),
        delivery_shard_ids=_loads_tuple(str(row["delivery_shard_ids_json"])),
        note=str(row["note"]),
    )


class BatchCheckpointStore:
    """Persistence adapter over a shared WAL sqlite connection."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self.conn = conn
        self.conn.executescript(_SCHEMA)

    # ------------------------------------------------------------------ batches

    def insert_batch_run(
        self,
        *,
        batch_id: str,
        idempotency_key: str,
        request_hash: str,
        status: str,
        priority: int,
        expected_depot_ids: Sequence[str],
        note: str,
        now: float | None = None,
    ) -> bool:
        """Insert a new batch row. Returns False when the batch_id already exists."""
        ts = now if now is not None else time.time()
        try:
            self.conn.execute("BEGIN IMMEDIATE")
            self.conn.execute(
                """
                INSERT INTO batch_runs (
                    batch_id, idempotency_key, request_hash, status, priority,
                    created_at, updated_at, expected_depot_ids_json, received_depot_ids_json,
                    note
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, '[]', ?)
                """,
                (
                    batch_id,
                    idempotency_key,
                    request_hash,
                    status,
                    priority,
                    ts,
                    ts,
                    json.dumps(list(expected_depot_ids), separators=(",", ":")),
                    note,
                ),
            )
            self.conn.execute("COMMIT")
            return True
        except sqlite3.IntegrityError:
            self.conn.execute("ROLLBACK")
            return False

    def get_batch_row(self, batch_id: str) -> sqlite3.Row | None:
        return self.conn.execute(
            "SELECT * FROM batch_runs WHERE batch_id = ?", (batch_id,)
        ).fetchone()

    def list_batch_rows(self, status: str | None = None) -> tuple[sqlite3.Row, ...]:
        if status is None:
            rows = self.conn.execute(
                "SELECT * FROM batch_runs ORDER BY created_at ASC, batch_id ASC"
            ).fetchall()
        else:
            rows = self.conn.execute(
                "SELECT * FROM batch_runs WHERE status = ? ORDER BY created_at ASC, batch_id ASC",
                (status,),
            ).fetchall()
        return tuple(rows)

    def update_batch_progress(
        self,
        batch_id: str,
        *,
        status: str,
        received_depot_ids: Sequence[str],
        report_count: int,
        submitted_item_count: int,
        ready_at: float | None,
        now: float | None = None,
    ) -> None:
        ts = now if now is not None else time.time()
        self.conn.execute(
            """
            UPDATE batch_runs SET status = ?, received_depot_ids_json = ?, report_count = ?,
                submitted_item_count = ?, ready_at = COALESCE(ready_at, ?), updated_at = ?
            WHERE batch_id = ?
            """,
            (
                status,
                json.dumps(list(received_depot_ids), separators=(",", ":")),
                report_count,
                submitted_item_count,
                ready_at,
                ts,
                batch_id,
            ),
        )

    def increment_retry_count(self, batch_id: str) -> None:
        self.conn.execute(
            "UPDATE batch_runs SET retry_count = retry_count + 1, updated_at = ? WHERE batch_id = ?",
            (time.time(), batch_id),
        )

    def mark_batch_ready(self, batch_id: str, now: float | None = None) -> None:
        ts = now if now is not None else time.time()
        self.conn.execute(
            "UPDATE batch_runs SET status = 'READY', ready_at = COALESCE(ready_at, ?), updated_at = ? WHERE batch_id = ?",
            (ts, ts, batch_id),
        )

    def finalize_delivery(
        self,
        *,
        batch_id: str,
        status: str,
        bound_norm_version: int,
        bound_lock_rev: int,
        bound_digest: str,
        result_digest: str,
        delivery_idem_key: str,
        ledger_norm_version: int,
        ledger_lock_rev: int,
        delivery_shard_ids: Sequence[str],
        binding_json: str,
        assembly_json: str | None,
        score_rows: Sequence[tuple[Any, ...]],
        delivery_entry: BatchLedgerEntry | None = None,
        now: float | None = None,
    ) -> None:
        """Atomically record the delivered batch, its audit bundle, scores, and ledger entry."""
        ts = now if now is not None else time.time()
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            self.conn.execute(
                """
                UPDATE batch_runs SET status = ?, updated_at = ?, delivered_at = ?,
                    bound_norm_version = ?, bound_lock_rev = ?, bound_digest = ?,
                    result_digest = ?, delivery_idem_key = ?, ledger_norm_version = ?,
                    ledger_lock_rev = ?, delivery_shard_ids_json = ?, binding_json = ?,
                    assembly_json = ?
                WHERE batch_id = ?
                """,
                (
                    status,
                    ts,
                    ts,
                    bound_norm_version,
                    bound_lock_rev,
                    bound_digest,
                    result_digest,
                    delivery_idem_key,
                    ledger_norm_version,
                    ledger_lock_rev,
                    json.dumps(list(delivery_shard_ids), separators=(",", ":")),
                    binding_json,
                    assembly_json,
                    batch_id,
                ),
            )
            if score_rows:
                self.conn.executemany(
                    """
                    INSERT OR REPLACE INTO batch_score_rows (
                        batch_id, canonical_key, depot_id, query_id, slot_idx, sku_code,
                        is_masked, mask_reason, score, click_prob
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    score_rows,
                )
            if delivery_entry is not None:
                self.conn.execute(
                    """
                    INSERT INTO batch_ledger_entries (
                        batch_id, kind, idempotency_key, payload_hash, summary_json, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        delivery_entry.batch_id,
                        delivery_entry.kind,
                        delivery_entry.idempotency_key,
                        delivery_entry.payload_hash,
                        json.dumps(delivery_entry.summary, sort_keys=True, separators=(",", ":")),
                        ts,
                    ),
                )
            self.conn.execute("COMMIT")
        except Exception:
            self.conn.execute("ROLLBACK")
            raise

    def mark_delivered_from_ledger(
        self,
        *,
        batch_id: str,
        delivery_idem_key: str,
        ledger_norm_version: int,
        ledger_lock_rev: int,
        delivery_shard_ids: Sequence[str],
        result_digest: str | None,
        now: float | None = None,
    ) -> None:
        """Recover a delivery whose global ledger commit survived a crash before local finalize."""
        ts = now if now is not None else time.time()
        self.conn.execute(
            """
            UPDATE batch_runs SET status = 'DELIVERED', updated_at = ?, delivered_at = COALESCE(delivered_at, ?),
                delivery_idem_key = ?, ledger_norm_version = ?, ledger_lock_rev = ?,
                delivery_shard_ids_json = ?, result_digest = COALESCE(result_digest, ?)
            WHERE batch_id = ?
            """,
            (
                ts,
                ts,
                delivery_idem_key,
                ledger_norm_version,
                ledger_lock_rev,
                json.dumps(list(delivery_shard_ids), separators=(",", ":")),
                result_digest,
                batch_id,
            ),
        )

    # ------------------------------------------------------------------ reports

    def insert_report(
        self,
        *,
        report_id: str,
        idempotency_key: str,
        batch_id: str,
        depot_id: str,
        chunk_index: int,
        payload_hash: str,
        item_count: int,
        canonical_key_count: int,
        payload_json: str,
        now: float | None = None,
    ) -> bool:
        ts = now if now is not None else time.time()
        try:
            self.conn.execute("BEGIN IMMEDIATE")
            self.conn.execute(
                """
                INSERT INTO batch_depot_reports (
                    report_id, idempotency_key, batch_id, depot_id, chunk_index, payload_hash,
                    item_count, canonical_key_count, payload_json, received_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    report_id,
                    idempotency_key,
                    batch_id,
                    depot_id,
                    chunk_index,
                    payload_hash,
                    item_count,
                    canonical_key_count,
                    payload_json,
                    ts,
                ),
            )
            self.conn.execute("COMMIT")
            return True
        except sqlite3.IntegrityError:
            self.conn.execute("ROLLBACK")
            return False

    def get_report(self, report_id: str) -> sqlite3.Row | None:
        return self.conn.execute(
            "SELECT * FROM batch_depot_reports WHERE report_id = ?", (report_id,)
        ).fetchone()

    def get_report_by_idem(self, idempotency_key: str) -> sqlite3.Row | None:
        return self.conn.execute(
            "SELECT * FROM batch_depot_reports WHERE idempotency_key = ?", (idempotency_key,)
        ).fetchone()

    def list_reports(self, batch_id: str) -> tuple[sqlite3.Row, ...]:
        return tuple(
            self.conn.execute(
                "SELECT * FROM batch_depot_reports WHERE batch_id = ? ORDER BY depot_id, chunk_index, report_id",
                (batch_id,),
            ).fetchall()
        )

    def load_report_payloads(self, batch_id: str) -> list[list[dict[str, Any]]]:
        rows = self.list_reports(batch_id)
        payloads: list[list[dict[str, Any]]] = []
        for row in rows:
            payloads.append(list(json.loads(str(row["payload_json"]))))
        return payloads

    # -------------------------------------------------------------- ledger entries

    def insert_ledger_entry(
        self,
        *,
        batch_id: str,
        kind: str,
        idempotency_key: str,
        payload_hash: str = "",
        summary: dict[str, Any] | None = None,
        now: float | None = None,
    ) -> bool:
        """Append a batch ledger entry. Returns False when the idempotency key already exists."""
        ts = now if now is not None else time.time()
        try:
            self.conn.execute(
                """
                INSERT INTO batch_ledger_entries (
                    batch_id, kind, idempotency_key, payload_hash, summary_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    batch_id,
                    kind,
                    idempotency_key,
                    payload_hash,
                    json.dumps(summary or {}, sort_keys=True, separators=(",", ":")),
                    ts,
                ),
            )
            return True
        except sqlite3.IntegrityError:
            return False

    def get_ledger_entry(self, idempotency_key: str) -> sqlite3.Row | None:
        return self.conn.execute(
            "SELECT * FROM batch_ledger_entries WHERE idempotency_key = ?", (idempotency_key,)
        ).fetchone()

    def list_ledger_entries(self, batch_id: str) -> tuple[BatchLedgerEntry, ...]:
        rows = self.conn.execute(
            "SELECT * FROM batch_ledger_entries WHERE batch_id = ? ORDER BY entry_id ASC",
            (batch_id,),
        ).fetchall()
        return tuple(
            BatchLedgerEntry(
                entry_id=int(r["entry_id"]),
                batch_id=str(r["batch_id"]),
                kind=str(r["kind"]),
                idempotency_key=str(r["idempotency_key"]),
                payload_hash=str(r["payload_hash"]),
                summary=json.loads(str(r["summary_json"] or "{}")),
                created_at=float(r["created_at"]),
            )
            for r in rows
        )

    def count_ledger_entries(self, batch_id: str | None = None, kind: str | None = None) -> int:
        sql = "SELECT COUNT(*) AS c FROM batch_ledger_entries WHERE 1=1"
        params: list[Any] = []
        if batch_id is not None:
            sql += " AND batch_id = ?"
            params.append(batch_id)
        if kind is not None:
            sql += " AND kind = ?"
            params.append(kind)
        row = self.conn.execute(sql, params).fetchone()
        return int(row["c"])

    # ------------------------------------------------------------ weight bindings

    def insert_weight_binding(
        self,
        *,
        batch_id: str,
        phase: str,
        norm_version: int,
        lock_rev: int,
        weight_digest: str,
        weights: Sequence[float],
        stats_valid_count: int,
        binding_json: str,
        now: float | None = None,
    ) -> WeightBindingRecord:
        ts = now if now is not None else time.time()
        cur = self.conn.execute(
            """
            INSERT INTO batch_weight_bindings (
                batch_id, phase, norm_version, lock_rev, weight_digest, weights_json,
                stats_valid_count, binding_json, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                batch_id,
                phase,
                norm_version,
                lock_rev,
                weight_digest,
                json.dumps(list(weights), separators=(",", ":")),
                stats_valid_count,
                binding_json,
                ts,
            ),
        )
        return WeightBindingRecord(
            binding_id=int(cur.lastrowid),
            batch_id=batch_id,
            phase=phase,
            norm_version=norm_version,
            lock_rev=lock_rev,
            weight_digest=weight_digest,
            weights=tuple(float(w) for w in weights),
            stats_valid_count=stats_valid_count,
            binding_json=binding_json,
            created_at=ts,
        )

    def list_weight_bindings(self, batch_id: str) -> tuple[WeightBindingRecord, ...]:
        rows = self.conn.execute(
            "SELECT * FROM batch_weight_bindings WHERE batch_id = ? ORDER BY binding_id ASC",
            (batch_id,),
        ).fetchall()
        return tuple(
            WeightBindingRecord(
                binding_id=int(r["binding_id"]),
                batch_id=str(r["batch_id"]),
                phase=str(r["phase"]),
                norm_version=int(r["norm_version"]),
                lock_rev=int(r["lock_rev"]),
                weight_digest=str(r["weight_digest"]),
                weights=tuple(float(x) for x in json.loads(str(r["weights_json"]))),
                stats_valid_count=int(r["stats_valid_count"]),
                binding_json=str(r["binding_json"]),
                created_at=float(r["created_at"]),
            )
            for r in rows
        )

    # ---------------------------------------------------------------- score rows

    def count_score_rows(self, batch_id: str) -> int:
        row = self.conn.execute(
            "SELECT COUNT(*) AS c FROM batch_score_rows WHERE batch_id = ?", (batch_id,)
        ).fetchone()
        return int(row["c"])

    def list_score_rows(self, batch_id: str) -> tuple[sqlite3.Row, ...]:
        return tuple(
            self.conn.execute(
                "SELECT * FROM batch_score_rows WHERE batch_id = ? ORDER BY canonical_key ASC",
                (batch_id,),
            ).fetchall()
        )
