from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import tempfile
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from sugar_pan_feats.sugar_wal_store import SugarWalStore

from .contracts import (
    AUDIT_CONFIG_INVALIDATION,
    AUDIT_FRAME_PROVENANCE,
    GENESIS_HASH,
    AuditChainVerification,
    AuditTamperError,
    ProvenanceAuditEntry,
    SnapshotExportResult,
)


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class PanFeatAuditService:
    """SHA-256 hash-chained provenance audit ledger with tamper detection and atomic JSON export."""

    def __init__(
        self,
        store: SugarWalStore | None = None,
        initial_config_hash: str = "seed-v1",
    ) -> None:
        self._store = store
        self._lock = threading.RLock()
        self._active_config_hash = initial_config_hash
        self._superseded_hashes: list[str] = []
        self._memory_entries: list[ProvenanceAuditEntry] = []

    @staticmethod
    def compute_record_hash(
        seq_no: int,
        prev_hash: str,
        config_hash: str,
        frame_id: str,
        pan_id: str,
        payload_json: str,
    ) -> str:
        material = f"{seq_no}|{prev_hash}|{config_hash}|{frame_id}|{pan_id}|{payload_json}"
        return hashlib.sha256(material.encode("utf-8")).hexdigest()

    @staticmethod
    def canonical_json(data: dict[str, Any]) -> str:
        return json.dumps(data, sort_keys=True, separators=(",", ":"), ensure_ascii=False)

    def active_config_hash(self) -> str:
        with self._lock:
            return self._active_config_hash

    def superseded_hashes(self) -> tuple[str, ...]:
        with self._lock:
            return tuple(self._superseded_hashes)

    def _append_entry(
        self,
        frame_id: str,
        pan_id: str,
        config_hash: str,
        payload: dict[str, Any],
    ) -> ProvenanceAuditEntry:
        created_at = _utc_now()
        payload_json = self.canonical_json(payload)

        with self._lock:
            if self._store is not None:
                def _tx(conn: sqlite3.Connection) -> ProvenanceAuditEntry:
                    last = conn.execute(
                        "SELECT seq_no, record_hash FROM pan_provenance_chain ORDER BY seq_no DESC LIMIT 1;"
                    ).fetchone()
                    next_seq = (int(last["seq_no"]) + 1) if last is not None else 1
                    prev_hash = str(last["record_hash"]) if last is not None else GENESIS_HASH
                    rec_hash = self.compute_record_hash(
                        seq_no=next_seq,
                        prev_hash=prev_hash,
                        config_hash=config_hash,
                        frame_id=frame_id,
                        pan_id=pan_id,
                        payload_json=payload_json,
                    )
                    conn.execute(
                        """
                        INSERT INTO pan_provenance_chain (
                            seq_no, frame_id, pan_id, config_hash, prev_hash,
                            record_hash, payload_json, created_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?);
                        """,
                        (
                            next_seq,
                            frame_id,
                            pan_id,
                            config_hash,
                            prev_hash,
                            rec_hash,
                            payload_json,
                            created_at,
                        ),
                    )
                    return ProvenanceAuditEntry(
                        seq_no=next_seq,
                        frame_id=frame_id,
                        pan_id=pan_id,
                        config_hash=config_hash,
                        prev_hash=prev_hash,
                        record_hash=rec_hash,
                        payload=dict(payload),
                        created_at=created_at,
                    )

                return self._store.run_immediate_tx(_tx)

            next_seq = len(self._memory_entries) + 1
            prev_hash = self._memory_entries[-1].record_hash if self._memory_entries else GENESIS_HASH
            rec_hash = self.compute_record_hash(
                seq_no=next_seq,
                prev_hash=prev_hash,
                config_hash=config_hash,
                frame_id=frame_id,
                pan_id=pan_id,
                payload_json=payload_json,
            )
            entry = ProvenanceAuditEntry(
                seq_no=next_seq,
                frame_id=frame_id,
                pan_id=pan_id,
                config_hash=config_hash,
                prev_hash=prev_hash,
                record_hash=rec_hash,
                payload=dict(payload),
                created_at=created_at,
            )
            self._memory_entries.append(entry)
            return entry

    def record_frame_provenance(
        self,
        frame_id: str,
        pan_id: str,
        config_hash: str,
        fallback_tier: str,
        degradation_codes: list[str],
        recommended_action: str,
        is_ood: bool,
        feature_digest: str,
    ) -> ProvenanceAuditEntry:
        payload = {
            "event_kind": AUDIT_FRAME_PROVENANCE,
            "fallback_tier": fallback_tier,
            "degradation_codes": list(degradation_codes),
            "recommended_action": recommended_action,
            "is_ood": bool(is_ood),
            "feature_digest": feature_digest,
        }
        return self._append_entry(
            frame_id=frame_id,
            pan_id=pan_id,
            config_hash=config_hash,
            payload=payload,
        )

    def record_frame_provenance_batch(
        self,
        requests: list[dict[str, Any]],
    ) -> list[ProvenanceAuditEntry]:
        """Append many frame provenance entries as one hash-chained batch.

        The chain math is identical to calling ``record_frame_provenance``
        sequentially in list order; only the SQLite transaction boundary is
        amortized (one ``BEGIN IMMEDIATE`` instead of one per frame).
        """
        if not requests:
            return []

        prepared: list[tuple[str, str, str, dict[str, Any]]] = []
        for req in requests:
            payload = {
                "event_kind": AUDIT_FRAME_PROVENANCE,
                "fallback_tier": str(req["fallback_tier"]),
                "degradation_codes": list(req.get("degradation_codes", [])),
                "recommended_action": str(req["recommended_action"]),
                "is_ood": bool(req["is_ood"]),
                "feature_digest": str(req["feature_digest"]),
            }
            prepared.append(
                (str(req["frame_id"]), str(req["pan_id"]), str(req["config_hash"]), payload)
            )

        with self._lock:
            if self._store is not None:
                def _tx(conn: sqlite3.Connection) -> list[ProvenanceAuditEntry]:
                    last = conn.execute(
                        "SELECT seq_no, record_hash FROM pan_provenance_chain ORDER BY seq_no DESC LIMIT 1;"
                    ).fetchone()
                    next_seq = (int(last["seq_no"]) + 1) if last is not None else 1
                    prev_hash = str(last["record_hash"]) if last is not None else GENESIS_HASH
                    entries: list[ProvenanceAuditEntry] = []
                    for frame_id, pan_id, config_hash, payload in prepared:
                        created_at = _utc_now()
                        payload_json = self.canonical_json(payload)
                        rec_hash = self.compute_record_hash(
                            seq_no=next_seq,
                            prev_hash=prev_hash,
                            config_hash=config_hash,
                            frame_id=frame_id,
                            pan_id=pan_id,
                            payload_json=payload_json,
                        )
                        conn.execute(
                            """
                            INSERT INTO pan_provenance_chain (
                                seq_no, frame_id, pan_id, config_hash, prev_hash,
                                record_hash, payload_json, created_at
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?);
                            """,
                            (
                                next_seq,
                                frame_id,
                                pan_id,
                                config_hash,
                                prev_hash,
                                rec_hash,
                                payload_json,
                                created_at,
                            ),
                        )
                        entries.append(
                            ProvenanceAuditEntry(
                                seq_no=next_seq,
                                frame_id=frame_id,
                                pan_id=pan_id,
                                config_hash=config_hash,
                                prev_hash=prev_hash,
                                record_hash=rec_hash,
                                payload=dict(payload),
                                created_at=created_at,
                            )
                        )
                        prev_hash = rec_hash
                        next_seq += 1
                    return entries

                return self._store.run_immediate_tx(_tx)

            entries = []
            next_seq = len(self._memory_entries) + 1
            prev_hash = self._memory_entries[-1].record_hash if self._memory_entries else GENESIS_HASH
            for frame_id, pan_id, config_hash, payload in prepared:
                created_at = _utc_now()
                payload_json = self.canonical_json(payload)
                rec_hash = self.compute_record_hash(
                    seq_no=next_seq,
                    prev_hash=prev_hash,
                    config_hash=config_hash,
                    frame_id=frame_id,
                    pan_id=pan_id,
                    payload_json=payload_json,
                )
                entry = ProvenanceAuditEntry(
                    seq_no=next_seq,
                    frame_id=frame_id,
                    pan_id=pan_id,
                    config_hash=config_hash,
                    prev_hash=prev_hash,
                    record_hash=rec_hash,
                    payload=dict(payload),
                    created_at=created_at,
                )
                self._memory_entries.append(entry)
                entries.append(entry)
                prev_hash = rec_hash
                next_seq += 1
            return entries

    def on_config_invalidated(self, old_hash: str, new_hash: str) -> ProvenanceAuditEntry:
        """Record contract hash transition and mark old config_hash as superseded."""
        with self._lock:
            if old_hash and old_hash != new_hash and old_hash not in self._superseded_hashes:
                self._superseded_hashes.append(old_hash)
            self._active_config_hash = new_hash
        return self._append_entry(
            frame_id=f"CONTRACT-ROTATION-{new_hash[:10]}",
            pan_id="CONTRACT_VAULT",
            config_hash=new_hash,
            payload={
                "event_kind": AUDIT_CONFIG_INVALIDATION,
                "old_config_hash": old_hash,
                "new_config_hash": new_hash,
            },
        )

    def list_entries(self, config_hash_filter: str | None = None) -> list[ProvenanceAuditEntry]:
        with self._lock:
            if self._store is not None:
                rows = self._store.query_all(
                    "SELECT seq_no, frame_id, pan_id, config_hash, prev_hash, record_hash, payload_json, created_at "
                    "FROM pan_provenance_chain ORDER BY seq_no ASC;"
                )
                entries = [
                    ProvenanceAuditEntry(
                        seq_no=int(r["seq_no"]),
                        frame_id=str(r["frame_id"]),
                        pan_id=str(r["pan_id"]),
                        config_hash=str(r["config_hash"]),
                        prev_hash=str(r["prev_hash"]),
                        record_hash=str(r["record_hash"]),
                        payload=json.loads(str(r["payload_json"])),
                        created_at=str(r["created_at"]),
                    )
                    for r in rows
                ]
            else:
                entries = list(self._memory_entries)

        if config_hash_filter is not None:
            entries = [e for e in entries if e.config_hash == config_hash_filter]
        return entries

    def verify_chain(self, raise_on_tamper: bool = False) -> AuditChainVerification:
        entries = self.list_entries()
        expected_prev = GENESIS_HASH
        expected_seq = 1
        broken_seqs: list[int] = []
        reasons: list[str] = []

        for entry in entries:
            if entry.seq_no != expected_seq:
                broken_seqs.append(entry.seq_no)
                reasons.append(f"Sequence gap at seq_no={entry.seq_no} (expected {expected_seq})")
            if entry.prev_hash != expected_prev:
                broken_seqs.append(entry.seq_no)
                reasons.append(f"prev_hash mismatch at seq_no={entry.seq_no}")
            payload_json = self.canonical_json(entry.payload)
            recomputed = self.compute_record_hash(
                seq_no=entry.seq_no,
                prev_hash=entry.prev_hash,
                config_hash=entry.config_hash,
                frame_id=entry.frame_id,
                pan_id=entry.pan_id,
                payload_json=payload_json,
            )
            if recomputed != entry.record_hash:
                broken_seqs.append(entry.seq_no)
                reasons.append(f"record_hash tamper detected at seq_no={entry.seq_no}")

            expected_prev = entry.record_hash
            expected_seq = entry.seq_no + 1

        unique_broken = tuple(sorted(set(broken_seqs)))
        valid = len(unique_broken) == 0
        head_hash = entries[-1].record_hash if entries else GENESIS_HASH

        if not valid and raise_on_tamper:
            raise AuditTamperError(list(unique_broken), "; ".join(reasons))

        return AuditChainVerification(
            valid=valid,
            total_entries=len(entries),
            head_hash=head_hash,
            active_config_hash=self.active_config_hash(),
            superseded_hashes=self.superseded_hashes(),
            broken_seq_nos=unique_broken,
            mismatch_reasons=tuple(reasons),
        )

    def tamper_entry_for_test(self, seq_no: int, mutated_frame_id: str) -> None:
        """Mutate stored frame_id directly to exercise tamper detection in unit tests."""
        with self._lock:
            if self._store is not None:
                def _tx(conn: sqlite3.Connection) -> None:
                    conn.execute(
                        "UPDATE pan_provenance_chain SET frame_id = ? WHERE seq_no = ?;",
                        (mutated_frame_id, seq_no),
                    )
                self._store.run_immediate_tx(_tx)
            else:
                for idx, e in enumerate(self._memory_entries):
                    if e.seq_no == seq_no:
                        self._memory_entries[idx] = ProvenanceAuditEntry(
                            seq_no=e.seq_no,
                            frame_id=mutated_frame_id,
                            pan_id=e.pan_id,
                            config_hash=e.config_hash,
                            prev_hash=e.prev_hash,
                            record_hash=e.record_hash,
                            payload=e.payload,
                            created_at=e.created_at,
                        )
                        break

    def export_snapshot_atomic(self, output_path: str | Path) -> SnapshotExportResult:
        target = Path(output_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        verification = self.verify_chain(raise_on_tamper=False)
        entries = self.list_entries()
        exported_at = _utc_now()
        snapshot_doc = {
            "exported_at": exported_at,
            "verification": verification.to_dict(),
            "entries": [e.to_dict() for e in entries],
        }
        encoded = json.dumps(snapshot_doc, indent=2, ensure_ascii=False).encode("utf-8")

        fd, tmp_name = tempfile.mkstemp(prefix=".audit_snap_", suffix=".tmp", dir=str(target.parent))
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(encoded)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_name, target)
        except Exception:
            if os.path.exists(tmp_name):
                os.unlink(tmp_name)
            raise

        return SnapshotExportResult(
            output_path=str(target),
            entry_count=len(entries),
            head_hash=verification.head_hash,
            chain_valid=verification.valid,
            bytes_written=len(encoded),
            exported_at=exported_at,
        )
