from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

DEFAULT_EPS: float = 1e-8

MONITORED_CHANNELS: tuple[str, ...] = (
    "massecuite_brix_bx",
    "apparent_purity_pct",
    "vacuum_kpa",
    "massecuite_temp_c",
    "conductivity_ms_cm",
    "supersat_ratio",
    "agitator_load_ratio",
)

STAT_OK = "STAT_OK"
STAT_CONSTANT_ZERO_VAR = "STAT_CONSTANT_ZERO_VAR"
STAT_MISSING_CHANNEL = "STAT_MISSING_CHANNEL"


@dataclass
class WelfordAccumulatorState:
    channel: str
    count: int = 0
    mean: float = 0.0
    m2: float = 0.0
    min_val: float | None = None
    max_val: float | None = None


@dataclass(frozen=True)
class FeatureNormStats:
    channel: str
    count: int
    mean: float
    variance: float
    std: float
    eps: float = DEFAULT_EPS
    is_constant: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "channel": self.channel,
            "count": self.count,
            "mean": self.mean,
            "variance": self.variance,
            "std": self.std,
            "eps": self.eps,
            "is_constant": self.is_constant,
        }


@dataclass
class StandardizedPanVector:
    z_scores: dict[str, float]
    channel_status: dict[str, str]
    l2_norm: float
    raw_values: dict[str, float] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "z_scores": dict(self.z_scores),
            "channel_status": dict(self.channel_status),
            "l2_norm": self.l2_norm,
        }


@dataclass
class PanStatBatchSummary:
    sample_count: int
    stats_by_channel: dict[str, FeatureNormStats]
    constant_channels: tuple[str, ...]
