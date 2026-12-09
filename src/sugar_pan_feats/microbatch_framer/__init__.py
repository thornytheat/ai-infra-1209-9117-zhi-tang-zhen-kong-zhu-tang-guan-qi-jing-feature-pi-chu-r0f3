"""Variable-length cross-generation micro-batch merge framing subsystem.

Public entry points:

* :class:`MicroBatchFramerService` -- idempotent micro-batch ingestion,
  per-pan reassembly, deterministic canonical frame planning and routing
  adjudication (mixed length-bucketed batches vs pan-isolated solo runs).
* :class:`SeasonFramingReport` / :class:`FuzzReport` / :class:`BenchmarkReport`
  -- verifiable report contracts emitted by the CLI ``run`` / ``fuzz`` /
  ``fault-replay`` / ``bench`` subcommands.
"""

from .contracts import (
    MB_BASELINE_MISMATCH,
    MB_BASELINE_MATCH,
    MB_BATCH_CONTENT_CONFLICT,
    MB_BATCH_DUPLICATE_REPLAY,
    MB_BATCH_ACCEPTED,
    MB_FRAME_FRESH,
    MB_FRAME_REPLAY_CACHED,
    MB_ROUTING_AUTO,
    MB_ROUTING_MIXED,
    MB_ROUTING_PAN_ISOLATED,
    BatchIngestOutcome,
    BenchmarkReport,
    FuzzCheckResult,
    FuzzReport,
    MicroBatchConflictError,
    RoutingDecision,
    SanitizedMessage,
    SeasonFramingReport,
    StrategyMetrics,
)
from .service import MicroBatchFramerService, PlaceholderSanitizer, PanStream

__all__ = [
    "MicroBatchFramerService",
    "PlaceholderSanitizer",
    "PanStream",
    "BatchIngestOutcome",
    "BenchmarkReport",
    "FuzzCheckResult",
    "FuzzReport",
    "MicroBatchConflictError",
    "RoutingDecision",
    "SanitizedMessage",
    "SeasonFramingReport",
    "StrategyMetrics",
    "MB_BATCH_ACCEPTED",
    "MB_BATCH_DUPLICATE_REPLAY",
    "MB_BATCH_CONTENT_CONFLICT",
    "MB_FRAME_FRESH",
    "MB_FRAME_REPLAY_CACHED",
    "MB_ROUTING_AUTO",
    "MB_ROUTING_MIXED",
    "MB_ROUTING_PAN_ISOLATED",
    "MB_BASELINE_MATCH",
    "MB_BASELINE_MISMATCH",
]
