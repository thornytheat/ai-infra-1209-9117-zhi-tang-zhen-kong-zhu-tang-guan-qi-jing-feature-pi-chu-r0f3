from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

PAD_VALUE: float = 0.0

ACTION_CLASSES: tuple[str, ...] = (
    "HOLD_CONCENTRATE",
    "SEED_SLURRY_NOW",
    "DILUTE_OVERSAT",
)

DEFAULT_PACK_CHANNELS: tuple[str, ...] = (
    "massecuite_brix_bx",
    "apparent_purity_pct",
    "vacuum_kpa",
    "massecuite_temp_c",
    "conductivity_ms_cm",
    "supersat_ratio",
    "agitator_load_ratio",
)

OOD_ACCEPTED = "IN_DISTRIBUTION"
OOD_REJECTED = "OOD_HELMHOLTZ_REJECTED"
EMPTY_SEQUENCE = "EMPTY_SEQUENCE_MASKED"


@dataclass(frozen=True)
class HelmholtzCalibrationConfig:
    temperature: float = 1.35
    ood_energy_threshold: float = -0.45
    ood_distance_threshold: float = 6.5


@dataclass(frozen=True)
class PanSequenceSample:
    sample_id: str
    pan_id: str
    steps: tuple[dict[str, float], ...]


@dataclass
class PackedPanBatch:
    batch_size: int
    max_seq_len: int
    feature_names: tuple[str, ...]
    sample_ids: tuple[str, ...]
    tensor: list[list[list[float]]]
    valid_mask: list[list[int]]
    valid_lengths: tuple[int, ...]


@dataclass
class PanSeedPrediction:
    sample_id: str
    recommended_action: str
    calibrated_probs: dict[str, float]
    raw_logits: tuple[float, float, float]
    helmholtz_energy: float
    standardized_distance: float
    is_ood: bool
    status_code: str
    valid_steps_used: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "sample_id": self.sample_id,
            "recommended_action": self.recommended_action,
            "calibrated_probs": dict(self.calibrated_probs),
            "raw_logits": list(self.raw_logits),
            "helmholtz_energy": self.helmholtz_energy,
            "standardized_distance": self.standardized_distance,
            "is_ood": self.is_ood,
            "status_code": self.status_code,
            "valid_steps_used": self.valid_steps_used,
        }


@dataclass
class BatchInferenceReport:
    batch_size: int
    max_seq_len: int
    predictions: list[PanSeedPrediction] = field(default_factory=list)
    ood_rejected_count: int = 0
    empty_sequence_count: int = 0
