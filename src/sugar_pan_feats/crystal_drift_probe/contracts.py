from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

DRIFT_OK = "DRIFT_OK"
DRIFT_MODERATE = "DRIFT_MODERATE"
DRIFT_SEVERE = "DRIFT_SEVERE"

BUCKET_VALID = "BUCKET_VALID"
BUCKET_EMPTY_REF = "BUCKET_EMPTY_REF"
BUCKET_EMPTY_CUR = "BUCKET_EMPTY_CUR"
BUCKET_BOTH_EMPTY = "BUCKET_BOTH_EMPTY"

SLICE_VALID = "SLICE_VALID"
SLICE_NO_POSITIVES = "SLICE_NO_POSITIVES"
SLICE_NO_NEGATIVES = "SLICE_NO_NEGATIVES"
SLICE_EMPTY = "SLICE_EMPTY"


@dataclass(frozen=True)
class BucketDriftDetail:
    bucket_index: int
    lower_bound: float
    upper_bound: float
    ref_count: int
    cur_count: int
    ref_share: float
    cur_share: float
    psi_contribution: float
    bucket_status: str


@dataclass
class ChannelDriftReport:
    channel: str
    ref_total: int
    cur_total: int
    ref_missing_rate: float
    cur_missing_rate: float
    psi: float
    ks_stat: float
    drift_status: str
    empty_bucket_indices: tuple[int, ...]
    buckets: list[BucketDriftDetail] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "channel": self.channel,
            "ref_total": self.ref_total,
            "cur_total": self.cur_total,
            "ref_missing_rate": self.ref_missing_rate,
            "cur_missing_rate": self.cur_missing_rate,
            "psi": self.psi,
            "ks_stat": self.ks_stat,
            "drift_status": self.drift_status,
            "empty_bucket_indices": list(self.empty_bucket_indices),
            "bucket_count": len(self.buckets),
        }


@dataclass(frozen=True)
class SliceClassificationEval:
    slice_name: str
    total_count: int
    positive_count: int
    negative_count: int
    positive_rate: float
    accuracy: float | None
    precision: float | None
    recall: float | None
    f1: float | None
    pr_auc: float | None
    status_code: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "slice_name": self.slice_name,
            "total_count": self.total_count,
            "positive_count": self.positive_count,
            "negative_count": self.negative_count,
            "positive_rate": self.positive_rate,
            "accuracy": self.accuracy,
            "precision": self.precision,
            "recall": self.recall,
            "f1": self.f1,
            "pr_auc": self.pr_auc,
            "status_code": self.status_code,
        }


@dataclass
class DriftProbeReport:
    channel_reports: dict[str, ChannelDriftReport]
    slice_evaluations: dict[str, SliceClassificationEval]
    overall_status: str
    alert_channels: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "overall_status": self.overall_status,
            "alert_channels": list(self.alert_channels),
            "channels": {k: v.to_dict() for k, v in self.channel_reports.items()},
            "slices": {k: v.to_dict() for k, v in self.slice_evaluations.items()},
        }
