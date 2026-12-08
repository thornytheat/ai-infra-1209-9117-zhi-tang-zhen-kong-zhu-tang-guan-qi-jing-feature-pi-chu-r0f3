from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

BRIX_MIN: float = 35.0
BRIX_MAX: float = 96.0
DEFAULT_MAX_HEARTBEAT_AGE_SEC: float = 180.0
EMERGENCY_SAFE_BRIX_FLOOR: float = 78.5

TIER_1_LIVE = "TIER_1_LIVE_SENSOR"
TIER_2_RECENT_WINDOW = "TIER_2_RECENT_PAN_WINDOW"
TIER_3_PAN_BASELINE = "TIER_3_PAN_TYPE_BASELINE"
TIER_4_GLOBAL_SAFE_FLOOR = "TIER_4_GLOBAL_SAFE_DEFAULT"

REFRACT_LIVE_OK = "REFRACT_LIVE_OK"
REFRACT_DROPOUT_ZERO = "REFRACT_DROPOUT_ZERO"
REFRACT_SPIKE_OUT_OF_RANGE = "REFRACT_SPIKE_OUT_OF_RANGE"
REFRACT_STALE_HEARTBEAT = "REFRACT_STALE_HEARTBEAT"
REFRACT_SENSOR_FLAGGED_FOULED = "REFRACT_SENSOR_FLAGGED_FOULED"
REFRACT_TIER2_WINDOW_RECOVERY = "REFRACT_TIER2_WINDOW_RECOVERY"
REFRACT_TIER3_BASELINE_FALLBACK = "REFRACT_TIER3_BASELINE_FALLBACK"
REFRACT_TIER4_EMERGENCY_FLOOR = "REFRACT_TIER4_EMERGENCY_FLOOR"


@dataclass(frozen=True)
class SensorReading:
    event_ts: str
    brix_bx: float | None
    refract_ok: bool = True
    conductivity_ms_cm: float | None = None
    heartbeat_age_sec: float = 0.0


@dataclass(frozen=True)
class PanBaselineEntry:
    pan_type: str
    brix_band: str
    baseline_brix: float
    baseline_purity: float
    baseline_temp_c: float
    sample_count: int
    config_hash: str


@dataclass(frozen=True)
class MuxConfigSnapshot:
    config_hash: str
    brix_min: float
    brix_max: float
    max_heartbeat_age_sec: float
    cache_entries: int
    invalidations: int


@dataclass
class FallbackResolution:
    pan_id: str
    pan_type: str
    brix_band: str
    resolved_brix_bx: float
    fallback_tier: str
    confidence: float
    config_hash: str
    cache_hit: bool
    degradation_codes: list[str] = field(default_factory=list)
    window_samples_used: int = 0
    detail: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "pan_id": self.pan_id,
            "pan_type": self.pan_type,
            "brix_band": self.brix_band,
            "resolved_brix_bx": self.resolved_brix_bx,
            "fallback_tier": self.fallback_tier,
            "confidence": self.confidence,
            "config_hash": self.config_hash,
            "cache_hit": self.cache_hit,
            "degradation_codes": list(self.degradation_codes),
            "window_samples_used": self.window_samples_used,
            "detail": self.detail,
        }
