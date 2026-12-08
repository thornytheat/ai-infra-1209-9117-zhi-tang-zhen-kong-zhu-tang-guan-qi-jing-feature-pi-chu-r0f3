from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

GENESIS_HASH: str = "0" * 64

AUDIT_FRAME_PROVENANCE = "FRAME_PROVENANCE"
AUDIT_CONFIG_INVALIDATION = "CONFIG_HASH_INVALIDATION"


class AuditTamperError(RuntimeError):
    """Raised when hash chain verification detects tampering or sequence breaks."""

    def __init__(self, broken_seq_nos: list[int], detail: str) -> None:
        self.broken_seq_nos = list(broken_seq_nos)
        super().__init__(detail)


@dataclass(frozen=True)
class ProvenanceAuditEntry:
    seq_no: int
    frame_id: str
    pan_id: str
    config_hash: str
    prev_hash: str
    record_hash: str
    payload: dict[str, Any]
    created_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq_no": self.seq_no,
            "frame_id": self.frame_id,
            "pan_id": self.pan_id,
            "config_hash": self.config_hash,
            "prev_hash": self.prev_hash,
            "record_hash": self.record_hash,
            "payload": dict(self.payload),
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class AuditChainVerification:
    valid: bool
    total_entries: int
    head_hash: str
    active_config_hash: str
    superseded_hashes: tuple[str, ...]
    broken_seq_nos: tuple[int, ...] = ()
    mismatch_reasons: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "valid": self.valid,
            "total_entries": self.total_entries,
            "head_hash": self.head_hash,
            "active_config_hash": self.active_config_hash,
            "superseded_hashes": list(self.superseded_hashes),
            "broken_seq_nos": list(self.broken_seq_nos),
            "mismatch_reasons": list(self.mismatch_reasons),
        }


@dataclass(frozen=True)
class SnapshotExportResult:
    output_path: str
    entry_count: int
    head_hash: str
    chain_valid: bool
    bytes_written: int
    exported_at: str
