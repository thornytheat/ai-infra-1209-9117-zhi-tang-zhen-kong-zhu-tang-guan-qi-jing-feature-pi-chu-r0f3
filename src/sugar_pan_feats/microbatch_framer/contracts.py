"""Micro-batch merge framing contracts.

The crushing-season ingress delivers cross-generation (v1 refractometer /
v2 normalized / v3 new brix meter) telemetry as variable-length micro-batches
that may be shuffled and retried.  This module defines the canonical
ingestion, sanitization, reassembly and routing vocabulary used by
:class:`sugar_pan_feats.microbatch_framer.service.MicroBatchFramerService`.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

# ---------------------------------------------------------------------------
# Reason codes (append to docs/SPEC.md degradation code table)
# ---------------------------------------------------------------------------

MB_BATCH_ACCEPTED = "MB_BATCH_ACCEPTED"
MB_BATCH_DUPLICATE_REPLAY = "MB_BATCH_DUPLICATE_REPLAY"
MB_BATCH_CONTENT_CONFLICT = "MB_BATCH_CONTENT_CONFLICT"
MB_EVENT_DEDUPED = "MB_EVENT_DEDUPED"
MB_PLACEHOLDER_NULL_STRIPPED = "MB_PLACEHOLDER_NULL_STRIPPED"
MB_PLACEHOLDER_TOKEN_STRIPPED = "MB_PLACEHOLDER_TOKEN_STRIPPED"
MB_PLACEHOLDER_SENTINEL_STRIPPED = "MB_PLACEHOLDER_SENTINEL_STRIPPED"
MB_PLACEHOLDER_NONFINITE_STRIPPED = "MB_PLACEHOLDER_NONFINITE_STRIPPED"
MB_UNPARSEABLE_VALUE_STRIPPED = "MB_UNPARSEABLE_VALUE_STRIPPED"
MB_PURITY_BASELINE_FALLBACK = "MB_PURITY_BASELINE_FALLBACK"
MB_TEMP_BASELINE_FALLBACK = "MB_TEMP_BASELINE_FALLBACK"
MB_CROSSGEN_PER_MESSAGE = "MB_CROSSGEN_PER_MESSAGE"
MB_ROUTING_AUTO = "MB_ROUTING_AUTO_ADJUDICATED"
MB_ROUTING_MIXED = "MB_ROUTING_MIXED_LENGTH_BUCKETS"
MB_ROUTING_PAN_ISOLATED = "MB_ROUTING_PAN_ISOLATED"
MB_FRAME_FRESH = "MB_FRAME_FRESH"
MB_FRAME_REPLAY_CACHED = "MB_FRAME_REPLAY_CACHED"
MB_BASELINE_MATCH = "MB_CONTINUOUS_BASELINE_MATCH"
MB_BASELINE_MISMATCH = "MB_CONTINUOUS_BASELINE_MISMATCH"

# ---------------------------------------------------------------------------
# Placeholder handling
# ---------------------------------------------------------------------------

#: String tokens gateways use for "no reading".  Comparison is case-insensitive
#: and whitespace-trimmed.
PLACEHOLDER_TOKENS: frozenset[str] = frozenset(
    {
        "",
        "na",
        "n/a",
        "n.a.",
        "n.a",
        "null",
        "none",
        "nil",
        "nan",
        "undefined",
        "unknown",
        "missing",
        "--",
        "---",
        "-",
        "?",
        "??",
        "???",
        "占位",
        "占位符",
        "缺失",
        "无",
        "空",
        "空值",
        "暂无",
        "待补",
    }
)

#: Numeric sentinels emitted by legacy PLC/ gateway bridges for invalid slots.
PLACEHOLDER_SENTINELS: frozenset[float] = frozenset(
    {-999.0, -9999.0, -99999.0, -999999.0, 9999.0, 99999.0, 999999.0}
)

#: Metadata / routing keys that must never be numerically sanitized as channels.
METADATA_KEYS: frozenset[str] = frozenset(
    {
        "event_ts",
        "event_id",
        "message_id",
        "source_id",
        "source",
        "pan_id",
        "pan_type",
        "brix_band",
        "schema_generation",
        "batch_id",
        "frame_id",
        "frame_cutoff_ts",
        "refract_ok",
        "heartbeat_age_sec",
        "received_at",
        "ingest_seq",
    }
)

#: Channel aliases that feed the supersaturation calculation directly.
PURITY_ALIASES: tuple[str, ...] = (
    "apparent_purity_pct",
    "purity_pct",
    "purity",
)
TEMP_ALIASES: tuple[str, ...] = (
    "massecuite_temp_c",
    "temp_c",
    "temperature_c",
)


class MicroBatchConflictError(ValueError):
    """Raised when a retried ``batch_id`` carries different content."""

    error_code = MB_BATCH_CONTENT_CONFLICT

    def __init__(self, batch_id: str, existing_hash: str, incoming_hash: str) -> None:
        self.batch_id = batch_id
        self.existing_hash = existing_hash
        self.incoming_hash = incoming_hash
        super().__init__(
            f"Micro-batch {batch_id!r} replay content mismatch: "
            f"ledger={existing_hash[:12]} incoming={incoming_hash[:12]}"
        )


@dataclass(frozen=True)
class SanitizedMessage:
    event_key: str
    pan_id: str
    pan_type: str
    brix_band: str
    generation: str
    event_ts: str
    event_epoch: float
    clean: dict[str, Any]
    dropped: tuple[dict[str, str], ...] = ()
    codes: tuple[str, ...] = ()
    source_batch_id: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_key": self.event_key,
            "pan_id": self.pan_id,
            "pan_type": self.pan_type,
            "brix_band": self.brix_band,
            "schema_generation": self.generation,
            "event_ts": self.event_ts,
            "clean_message": dict(self.clean),
            "dropped_fields": [dict(d) for d in self.dropped],
            "codes": list(self.codes),
            "source_batch_id": self.source_batch_id,
        }


@dataclass(frozen=True)
class BatchIngestOutcome:
    batch_id: str
    content_hash: str
    duplicate: bool
    message_count: int
    new_event_count: int
    duplicate_event_count: int
    pan_ids: tuple[str, ...]
    replay_count: int
    codes: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "content_hash": self.content_hash,
            "duplicate_replay": self.duplicate,
            "message_count": self.message_count,
            "new_event_count": self.new_event_count,
            "duplicate_event_count": self.duplicate_event_count,
            "pan_ids": list(self.pan_ids),
            "replay_count": self.replay_count,
            "codes": list(self.codes),
        }


@dataclass(frozen=True)
class RoutingDecision:
    requested: str
    effective: str
    bucket_size: int
    bucket_count: int
    frame_count: int
    reasons: tuple[str, ...]
    batch_invariance_guarantee: str = "PER_SAMPLE_VALID_MASK_AND_LOCKED_STATS"

    def to_dict(self) -> dict[str, Any]:
        return {
            "requested_mode": self.requested,
            "effective_mode": self.effective,
            "bucket_size": self.bucket_size,
            "bucket_count": self.bucket_count,
            "frame_count": self.frame_count,
            "reasons": list(self.reasons),
            "batch_invariance_guarantee": self.batch_invariance_guarantee,
        }


@dataclass
class SeasonFramingReport:
    batch_count: int = 0
    batch_duplicate_count: int = 0
    batch_replay_total: int = 0
    message_count: int = 0
    event_new_count: int = 0
    event_dedup_count: int = 0
    pan_count: int = 0
    frame_count: int = 0
    frames_fresh: int = 0
    frames_replayed: int = 0
    placeholder_stripped: int = 0
    code_counts: dict[str, int] = field(default_factory=dict)
    routing: dict[str, Any] = field(default_factory=dict)
    ingest_outcomes: list[dict[str, Any]] = field(default_factory=list)
    frames: list[dict[str, Any]] = field(default_factory=list)
    baseline_check: dict[str, Any] = field(default_factory=dict)
    audit_verification: dict[str, Any] = field(default_factory=dict)
    storage: dict[str, Any] = field(default_factory=dict)
    elapsed_sec: float = 0.0
    framing_elapsed_sec: float = 0.0
    throughput_frames_per_sec: float = 0.0
    input_digest: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": "ok",
            "input_digest": self.input_digest,
            "batch_count": self.batch_count,
            "batch_duplicate_count": self.batch_duplicate_count,
            "batch_replay_total": self.batch_replay_total,
            "message_count": self.message_count,
            "event_new_count": self.event_new_count,
            "event_dedup_count": self.event_dedup_count,
            "pan_count": self.pan_count,
            "frame_count": self.frame_count,
            "frames_fresh": self.frames_fresh,
            "frames_replayed": self.frames_replayed,
            "placeholder_stripped": self.placeholder_stripped,
            "code_counts": dict(sorted(self.code_counts.items())),
            "routing_decision": self.routing,
            "ingest_outcomes": list(self.ingest_outcomes),
            "frames": self.frames,
            "continuous_baseline_check": self.baseline_check,
            "audit_verification": self.audit_verification,
            "storage": self.storage,
            "elapsed_sec": round(self.elapsed_sec, 6),
            "framing_elapsed_sec": round(self.framing_elapsed_sec, 6),
            "throughput_frames_per_sec": round(self.throughput_frames_per_sec, 3),
        }


@dataclass
class StrategyMetrics:
    strategy: str
    frames: int
    elapsed_sec: float
    throughput_fps: float
    peak_rss_kb: int
    tracemalloc_peak_kb: float
    repeats: int = 1
    elapsed_samples_sec: list[float] = field(default_factory=list)
    elapsed_stat: str = "median"

    def to_dict(self) -> dict[str, Any]:
        return {
            "strategy": self.strategy,
            "frames": self.frames,
            "elapsed_sec": round(self.elapsed_sec, 6),
            "elapsed_stat": self.elapsed_stat,
            "elapsed_samples_sec": [round(v, 6) for v in self.elapsed_samples_sec],
            "throughput_frames_per_sec": round(self.throughput_fps, 2),
            "peak_rss_kb": self.peak_rss_kb,
            "peak_rss_mb": round(self.peak_rss_kb / 1024.0, 2),
            "tracemalloc_peak_kb": round(self.tracemalloc_peak_kb, 1),
            "tracemalloc_peak_mb": round(self.tracemalloc_peak_kb / 1024.0, 2),
            "repeats": self.repeats,
        }


@dataclass
class BenchmarkReport:
    workload: dict[str, Any]
    strategies: dict[str, dict[str, Any]]
    gates: dict[str, Any]
    passed: bool
    thresholds: dict[str, float]

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": "passed" if self.passed else "TARGET_MISSED",
            "workload": self.workload,
            "strategies": self.strategies,
            "gates": self.gates,
            "thresholds": self.thresholds,
            "passed": self.passed,
        }


@dataclass
class FuzzCheckResult:
    name: str
    passed: bool
    detail: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {"name": self.name, "passed": self.passed, "detail": self.detail}


@dataclass
class FuzzReport:
    seed: int
    iterations: int
    checks: list[FuzzCheckResult] = field(default_factory=list)
    scenarios: list[dict[str, Any]] = field(default_factory=list)
    passed: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": "passed" if self.passed else "FAILED",
            "seed": self.seed,
            "iterations": self.iterations,
            "passed": self.passed,
            "checks": [c.to_dict() for c in self.checks],
            "scenarios": self.scenarios,
        }
