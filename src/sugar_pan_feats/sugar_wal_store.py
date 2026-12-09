from __future__ import annotations

import json
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class SugarWalStore:
    """SQLite WAL state store with automatic in-memory fallback when storage path is unwritable."""

    def __init__(self, db_path: str | Path) -> None:
        self.requested_path = Path(db_path)
        self._lock = threading.RLock()
        self.degraded_memory_mode = False
        self.degradation_reason: str | None = None
        self._conn = self._open_connection(self.requested_path)
        self._init_schema()

    def _open_connection(self, path: Path) -> sqlite3.Connection:
        try:
            if path.parent.exists() and not path.parent.is_dir():
                raise NotADirectoryError(f"Parent path is not a directory: {path.parent}")
            path.parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(str(path), check_same_thread=False, isolation_level=None)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.execute("PRAGMA busy_timeout=5000;")
            conn.execute("CREATE TABLE IF NOT EXISTS _wal_probe (id INTEGER PRIMARY KEY);")
            conn.execute("DROP TABLE _wal_probe;")
            return conn
        except (OSError, sqlite3.Error) as exc:
            self.degraded_memory_mode = True
            self.degradation_reason = f"SQLite path unwritable ({type(exc).__name__}: {exc}); fell back to :memory:"
            conn = sqlite3.connect(":memory:", check_same_thread=False, isolation_level=None)
            conn.row_factory = sqlite3.Row
            return conn

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS pan_contract_editions (
                    contract_key TEXT PRIMARY KEY,
                    active_version INTEGER NOT NULL,
                    schema_generation TEXT NOT NULL,
                    config_hash TEXT NOT NULL,
                    policy_json TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS pan_contract_history (
                    history_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    contract_key TEXT NOT NULL,
                    version INTEGER NOT NULL,
                    schema_generation TEXT NOT NULL,
                    config_hash TEXT NOT NULL,
                    action TEXT NOT NULL,
                    actor TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    policy_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS pan_invalidation_events (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    contract_key TEXT NOT NULL,
                    old_hash TEXT NOT NULL,
                    new_hash TEXT NOT NULL,
                    target_subsystems TEXT NOT NULL,
                    emitted_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS pan_provenance_chain (
                    seq_no INTEGER PRIMARY KEY AUTOINCREMENT,
                    frame_id TEXT NOT NULL,
                    pan_id TEXT NOT NULL,
                    config_hash TEXT NOT NULL,
                    prev_hash TEXT NOT NULL,
                    record_hash TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS pan_refract_baselines (
                    pan_type TEXT NOT NULL,
                    brix_band TEXT NOT NULL,
                    baseline_brix REAL NOT NULL,
                    baseline_purity REAL NOT NULL,
                    baseline_temp_c REAL NOT NULL,
                    sample_count INTEGER NOT NULL,
                    config_hash TEXT NOT NULL,
                    PRIMARY KEY (pan_type, brix_band)
                );
                CREATE TABLE IF NOT EXISTS pan_microbatch_ledger (
                    batch_id TEXT PRIMARY KEY,
                    content_hash TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    message_count INTEGER NOT NULL DEFAULT 0,
                    pan_count INTEGER NOT NULL DEFAULT 0,
                    frame_ids_json TEXT NOT NULL DEFAULT '[]',
                    status TEXT NOT NULL DEFAULT 'INGESTED',
                    replay_count INTEGER NOT NULL DEFAULT 0,
                    ingested_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS pan_micro_event (
                    event_key TEXT PRIMARY KEY,
                    pan_id TEXT NOT NULL,
                    pan_type TEXT NOT NULL,
                    event_ts TEXT NOT NULL,
                    event_epoch REAL NOT NULL,
                    generation TEXT NOT NULL,
                    batch_id TEXT NOT NULL,
                    content_hash TEXT NOT NULL,
                    payload_json TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_pan_micro_event_pan_time
                    ON pan_micro_event(pan_id, event_epoch);
                CREATE TABLE IF NOT EXISTS pan_frame_registry (
                    frame_id TEXT PRIMARY KEY,
                    pan_id TEXT NOT NULL,
                    cutoff_ts TEXT NOT NULL,
                    frame_digest TEXT NOT NULL,
                    result_json TEXT NOT NULL,
                    audit_seq_no INTEGER,
                    audit_record_hash TEXT,
                    batch_ids_json TEXT NOT NULL DEFAULT '[]',
                    created_at TEXT NOT NULL
                );
                """
            )

    def storage_status(self) -> dict[str, Any]:
        with self._lock:
            row = self._conn.execute("PRAGMA journal_mode;").fetchone()
            journal_mode = row[0] if row else "unknown"
        return {
            "requested_path": str(self.requested_path),
            "degraded_memory_mode": self.degraded_memory_mode,
            "degradation_reason": self.degradation_reason,
            "journal_mode": journal_mode,
        }

    def run_immediate_tx(self, fn: Any) -> Any:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                result = fn(self._conn)
                self._conn.execute("COMMIT;")
                return result
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise

    def query_all(self, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
            return [dict(row) for row in rows]

    def query_one(self, sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(sql, params).fetchone()
            return dict(row) if row is not None else None

    def upsert_refract_baselines(self, baselines: dict[str, dict[str, dict[str, Any]]], config_hash: str) -> int:
        inserted = 0

        def _tx(conn: sqlite3.Connection) -> int:
            count = 0
            for pan_type, bands in baselines.items():
                for band, spec in bands.items():
                    conn.execute(
                        """
                        INSERT INTO pan_refract_baselines (
                            pan_type, brix_band, baseline_brix, baseline_purity,
                            baseline_temp_c, sample_count, config_hash
                        ) VALUES (?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(pan_type, brix_band) DO UPDATE SET
                            baseline_brix = excluded.baseline_brix,
                            baseline_purity = excluded.baseline_purity,
                            baseline_temp_c = excluded.baseline_temp_c,
                            sample_count = excluded.sample_count,
                            config_hash = excluded.config_hash;
                        """,
                        (
                            pan_type,
                            band,
                            float(spec["brix"]),
                            float(spec["purity"]),
                            float(spec["temp_c"]),
                            int(spec.get("samples", 0)),
                            config_hash,
                        ),
                    )
                    count += 1
            return count

        inserted = self.run_immediate_tx(_tx)
        return inserted

    def load_refract_baselines(self) -> list[dict[str, Any]]:
        return self.query_all(
            "SELECT pan_type, brix_band, baseline_brix, baseline_purity, baseline_temp_c, sample_count, config_hash "
            "FROM pan_refract_baselines ORDER BY pan_type, brix_band;"
        )

    def append_invalidation_event(
        self, contract_key: str, old_hash: str, new_hash: str, targets: list[str]
    ) -> dict[str, Any]:
        emitted_at = utc_now_iso()
        targets_str = json.dumps(targets, ensure_ascii=False)

        def _tx(conn: sqlite3.Connection) -> int:
            cur = conn.execute(
                """
                INSERT INTO pan_invalidation_events (
                    contract_key, old_hash, new_hash, target_subsystems, emitted_at
                ) VALUES (?, ?, ?, ?, ?);
                """,
                (contract_key, old_hash, new_hash, targets_str, emitted_at),
            )
            return int(cur.lastrowid)

        event_id = self.run_immediate_tx(_tx)
        return {
            "event_id": event_id,
            "contract_key": contract_key,
            "old_hash": old_hash,
            "new_hash": new_hash,
            "target_subsystems": targets,
            "emitted_at": emitted_at,
        }

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    # ------------------------------------------------------------------
    # Micro-batch ingestion ledger, per-pan event store and frame registry
    # ------------------------------------------------------------------

    def microbatch_get(self, batch_id: str) -> dict[str, Any] | None:
        return self.query_one(
            "SELECT batch_id, content_hash, payload_json, message_count, pan_count, "
            "frame_ids_json, status, replay_count, ingested_at, updated_at "
            "FROM pan_microbatch_ledger WHERE batch_id = ?;",
            (batch_id,),
        )

    def microbatch_insert_ledger(
        self,
        batch_id: str,
        content_hash: str,
        payload_json: str,
        message_count: int,
        pan_count: int,
        now_iso: str,
    ) -> None:
        def _tx(conn: sqlite3.Connection) -> None:
            conn.execute(
                """
                INSERT INTO pan_microbatch_ledger (
                    batch_id, content_hash, payload_json, message_count, pan_count,
                    frame_ids_json, status, replay_count, ingested_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, '[]', 'INGESTED', 0, ?, ?);
                """,
                (batch_id, content_hash, payload_json, message_count, pan_count, now_iso, now_iso),
            )

        self.run_immediate_tx(_tx)

    def microbatch_record_replay(self, batch_id: str, now_iso: str) -> int:
        def _tx(conn: sqlite3.Connection) -> int:
            cur = conn.execute(
                "UPDATE pan_microbatch_ledger SET replay_count = replay_count + 1, updated_at = ? "
                "WHERE batch_id = ?;",
                (now_iso, batch_id),
            )
            return int(cur.rowcount)

        return self.run_immediate_tx(_tx)

    def microbatch_update_frame_ids(self, batch_id: str, frame_ids_json: str, now_iso: str) -> None:
        def _tx(conn: sqlite3.Connection) -> None:
            conn.execute(
                "UPDATE pan_microbatch_ledger SET frame_ids_json = ?, updated_at = ? WHERE batch_id = ?;",
                (frame_ids_json, now_iso, batch_id),
            )

        self.run_immediate_tx(_tx)

    def microbatch_ingest_batch(
        self,
        *,
        batch_id: str,
        content_hash: str,
        payload_json: str,
        message_count: int,
        pan_count: int,
        now_iso: str,
        event_rows: list[tuple[Any, ...]],
    ) -> dict[str, Any]:
        """Atomically record a batch ledger row and its deduplicated events.

        Returns ``status``: ``inserted`` (new batch), ``duplicate_same`` (retry
        with identical content; replay counter incremented, events re-ignored),
        or ``conflict`` (same batch_id, different content; nothing mutated).
        """
        def _tx(conn: sqlite3.Connection) -> dict[str, Any]:
            existing = conn.execute(
                "SELECT content_hash, replay_count FROM pan_microbatch_ledger WHERE batch_id = ?;",
                (batch_id,),
            ).fetchone()
            if existing is not None:
                if str(existing["content_hash"]) != content_hash:
                    return {
                        "status": "conflict",
                        "existing_hash": str(existing["content_hash"]),
                        "new_event_count": 0,
                        "duplicate_event_count": len(event_rows),
                        "replay_count": int(existing["replay_count"]),
                    }
                new_event_count = 0
                for row in event_rows:
                    cur = conn.execute(
                        """
                        INSERT OR IGNORE INTO pan_micro_event (
                            event_key, pan_id, pan_type, event_ts, event_epoch, generation,
                            batch_id, content_hash, payload_json
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);
                        """,
                        row,
                    )
                    new_event_count += int(cur.rowcount)
                conn.execute(
                    "UPDATE pan_microbatch_ledger SET replay_count = replay_count + 1, updated_at = ? "
                    "WHERE batch_id = ?;",
                    (now_iso, batch_id),
                )
                replay_row = conn.execute(
                    "SELECT replay_count FROM pan_microbatch_ledger WHERE batch_id = ?;",
                    (batch_id,),
                ).fetchone()
                return {
                    "status": "duplicate_same",
                    "existing_hash": content_hash,
                    "new_event_count": new_event_count,
                    "duplicate_event_count": len(event_rows) - new_event_count,
                    "replay_count": int(replay_row["replay_count"]) if replay_row else 1,
                }

            conn.execute(
                """
                INSERT INTO pan_microbatch_ledger (
                    batch_id, content_hash, payload_json, message_count, pan_count,
                    frame_ids_json, status, replay_count, ingested_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, '[]', 'INGESTED', 0, ?, ?);
                """,
                (batch_id, content_hash, payload_json, message_count, pan_count, now_iso, now_iso),
            )
            new_event_count = 0
            for row in event_rows:
                cur = conn.execute(
                    """
                    INSERT OR IGNORE INTO pan_micro_event (
                        event_key, pan_id, pan_type, event_ts, event_epoch, generation,
                        batch_id, content_hash, payload_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);
                    """,
                    row,
                )
                new_event_count += int(cur.rowcount)
            return {
                "status": "inserted",
                "existing_hash": None,
                "new_event_count": new_event_count,
                "duplicate_event_count": len(event_rows) - new_event_count,
                "replay_count": 0,
            }

        return self.run_immediate_tx(_tx)

    def micro_event_insert_ignore(
        self,
        event_key: str,
        pan_id: str,
        pan_type: str,
        event_ts: str,
        event_epoch: float,
        generation: str,
        batch_id: str,
        content_hash: str,
        payload_json: str,
    ) -> bool:
        """Insert one deduplicated event; returns True when newly stored."""
        rows = [
            (
                event_key,
                pan_id,
                pan_type,
                event_ts,
                event_epoch,
                generation,
                batch_id,
                content_hash,
                payload_json,
            )
        ]
        return self.micro_events_insert_ignore_many(rows) > 0

    def micro_events_insert_ignore_many(self, rows: list[tuple[Any, ...]]) -> int:
        """Insert many deduplicated events in one immediate transaction."""
        if not rows:
            return 0

        def _tx(conn: sqlite3.Connection) -> int:
            new_count = 0
            for row in rows:
                cur = conn.execute(
                    """
                    INSERT OR IGNORE INTO pan_micro_event (
                        event_key, pan_id, pan_type, event_ts, event_epoch, generation,
                        batch_id, content_hash, payload_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);
                    """,
                    row,
                )
                new_count += int(cur.rowcount)
            return new_count

        return int(self.run_immediate_tx(_tx))

    def micro_events_all(self) -> list[dict[str, Any]]:
        return self.query_all(
            "SELECT event_key, pan_id, pan_type, event_ts, event_epoch, generation, "
            "batch_id, content_hash, payload_json FROM pan_micro_event "
            "ORDER BY pan_id ASC, event_epoch ASC, event_key ASC;"
        )

    def frame_registry_get(self, frame_id: str) -> dict[str, Any] | None:
        return self.query_one(
            "SELECT frame_id, pan_id, cutoff_ts, frame_digest, result_json, "
            "audit_seq_no, audit_record_hash, batch_ids_json, created_at "
            "FROM pan_frame_registry WHERE frame_id = ?;",
            (frame_id,),
        )

    def frame_registry_get_many(self, frame_ids: list[str] | tuple[str, ...]) -> dict[str, dict[str, Any]]:
        ids = list(frame_ids)
        if not ids:
            return {}
        placeholders = ",".join("?" for _ in ids)
        rows = self.query_all(
            "SELECT frame_id, pan_id, cutoff_ts, frame_digest, result_json, "
            "audit_seq_no, audit_record_hash, batch_ids_json, created_at "
            f"FROM pan_frame_registry WHERE frame_id IN ({placeholders});",
            tuple(ids),
        )
        return {str(r["frame_id"]): r for r in rows}

    def frame_registry_upsert_many(self, rows: list[tuple[Any, ...]]) -> int:
        """Upsert many frame registry rows in one immediate transaction."""
        if not rows:
            return 0

        def _tx(conn: sqlite3.Connection) -> int:
            for row in rows:
                conn.execute(
                    """
                    INSERT INTO pan_frame_registry (
                        frame_id, pan_id, cutoff_ts, frame_digest, result_json,
                        audit_seq_no, audit_record_hash, batch_ids_json, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(frame_id) DO UPDATE SET
                        pan_id = excluded.pan_id,
                        cutoff_ts = excluded.cutoff_ts,
                        frame_digest = excluded.frame_digest,
                        result_json = excluded.result_json,
                        audit_seq_no = excluded.audit_seq_no,
                        audit_record_hash = excluded.audit_record_hash,
                        batch_ids_json = excluded.batch_ids_json;
                    """,
                    row,
                )
            return len(rows)

        return int(self.run_immediate_tx(_tx))

    def frame_registry_upsert(
        self,
        frame_id: str,
        pan_id: str,
        cutoff_ts: str,
        frame_digest: str,
        result_json: str,
        audit_seq_no: int | None,
        audit_record_hash: str | None,
        batch_ids_json: str,
        now_iso: str,
    ) -> None:
        def _tx(conn: sqlite3.Connection) -> None:
            conn.execute(
                """
                INSERT INTO pan_frame_registry (
                    frame_id, pan_id, cutoff_ts, frame_digest, result_json,
                    audit_seq_no, audit_record_hash, batch_ids_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(frame_id) DO UPDATE SET
                    pan_id = excluded.pan_id,
                    cutoff_ts = excluded.cutoff_ts,
                    frame_digest = excluded.frame_digest,
                    result_json = excluded.result_json,
                    audit_seq_no = excluded.audit_seq_no,
                    audit_record_hash = excluded.audit_record_hash,
                    batch_ids_json = excluded.batch_ids_json;
                """,
                (
                    frame_id,
                    pan_id,
                    cutoff_ts,
                    frame_digest,
                    result_json,
                    audit_seq_no,
                    audit_record_hash,
                    batch_ids_json,
                    now_iso,
                ),
            )

        self.run_immediate_tx(_tx)
