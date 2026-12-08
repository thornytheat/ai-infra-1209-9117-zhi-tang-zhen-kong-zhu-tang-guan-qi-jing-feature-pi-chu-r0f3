from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

ALLOWED_PAN_TYPES: tuple[str, ...] = (
    "A_MASSECUITE",
    "B_MASSECUITE",
    "C_MASSECUITE",
    "REFINERY_WHITE",
)

FUTURE_LAB_FIELDS: tuple[str, ...] = (
    "false_grain_lab_score",
    "centrifuge_yield_pct",
    "strike_purity_lab",
    "crystal_cv_lab",
)

PIT_CLEAN = "PIT_CLEAN"
PIT_FUTURE_LAB_REJECTED = "PIT_FUTURE_LAB_REJECTED"
PIT_FUTURE_TELEMETRY_DROPPED = "PIT_FUTURE_TELEMETRY_DROPPED"
PIT_OUT_OF_WINDOW_DROPPED = "PIT_OUT_OF_WINDOW_DROPPED"
PIT_EMBEDDED_LAB_STRIPPED = "PIT_EMBEDDED_LAB_STRIPPED"
PIT_EMPTY_TELEMETRY = "PIT_EMPTY_TELEMETRY"


def parse_iso_utc(ts_value: str | float | int) -> float:
    """Parse ISO-8601 string (Z or offset) or epoch seconds into UTC float seconds."""
    if isinstance(ts_value, (int, float)):
        return float(ts_value)
    raw = str(ts_value).strip()
    if not raw:
        raise ValueError("Timestamp string cannot be empty")
    if raw.endswith("Z") or raw.endswith("z"):
        raw = raw[:-1] + "+00:00"
    dt = datetime.fromisoformat(raw)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).timestamp()


@dataclass(frozen=True)
class PanTelemetryEvent:
    event_ts: str
    payload: dict[str, Any]
    source_id: str = "pan_plc"


@dataclass(frozen=True)
class LabAssayRecord:
    assay_id: str
    sample_ts: str
    available_ts: str
    apparent_purity_pct: float
    false_grain_lab_score: float | None = None
    centrifuge_yield_pct: float | None = None
    strike_purity_lab: float | None = None
    crystal_cv_lab: float | None = None


@dataclass(frozen=True)
class TimeLeakViolation:
    record_id: str
    record_kind: str
    reason_code: str
    cutoff_epoch: float
    observed_epoch: float
    detail: str


@dataclass(frozen=True)
class StreamGuardSummary:
    accepted_telemetry_count: int
    rejected_telemetry_count: int
    accepted_assay_count: int
    rejected_assay_count: int
    stripped_embedded_lab_count: int
    status_codes: tuple[str, ...]


@dataclass
class GuardedFeatureFrame:
    frame_id: str
    pan_id: str
    pan_type: str
    brix_band: str
    frame_cutoff_ts: str
    cutoff_epoch: float
    schema_generation: str
    valid_telemetry: list[dict[str, Any]]
    latest_telemetry: dict[str, Any]
    historical_assays: list[LabAssayRecord]
    historical_false_grain_avg: float | None
    historical_centrifuge_yield_avg: float | None
    historical_purity_pct: float | None
    violations: list[TimeLeakViolation] = field(default_factory=list)
    summary: StreamGuardSummary | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "frame_id": self.frame_id,
            "pan_id": self.pan_id,
            "pan_type": self.pan_type,
            "brix_band": self.brix_band,
            "frame_cutoff_ts": self.frame_cutoff_ts,
            "schema_generation": self.schema_generation,
            "valid_telemetry_count": len(self.valid_telemetry),
            "historical_assay_count": len(self.historical_assays),
            "historical_false_grain_avg": self.historical_false_grain_avg,
            "historical_centrifuge_yield_avg": self.historical_centrifuge_yield_avg,
            "historical_purity_pct": self.historical_purity_pct,
            "violations": [
                {
                    "record_id": v.record_id,
                    "record_kind": v.record_kind,
                    "reason_code": v.reason_code,
                    "detail": v.detail,
                }
                for v in self.violations
            ],
            "status_codes": list(self.summary.status_codes) if self.summary else [],
        }
