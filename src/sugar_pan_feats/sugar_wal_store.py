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
