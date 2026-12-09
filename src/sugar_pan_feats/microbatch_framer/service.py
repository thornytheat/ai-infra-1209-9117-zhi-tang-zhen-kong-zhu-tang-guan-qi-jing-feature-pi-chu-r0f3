from __future__ import annotations

import hashlib
import json
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, TYPE_CHECKING

from sugar_pan_feats.brix_schema_bridge.contracts import SCHEMA_GENERATIONS
from sugar_pan_feats.pan_stream_guard.contracts import ALLOWED_PAN_TYPES, parse_iso_utc

from .contracts import (
    MB_BATCH_ACCEPTED,
    MB_BATCH_DUPLICATE_REPLAY,
    MB_CROSSGEN_PER_MESSAGE,
    MB_EVENT_DEDUPED,
    MB_FRAME_FRESH,
    MB_FRAME_REPLAY_CACHED,
    MB_PLACEHOLDER_NONFINITE_STRIPPED,
    MB_PLACEHOLDER_NULL_STRIPPED,
    MB_PLACEHOLDER_SENTINEL_STRIPPED,
    MB_PLACEHOLDER_TOKEN_STRIPPED,
    MB_PURITY_BASELINE_FALLBACK,
    MB_ROUTING_AUTO,
    MB_ROUTING_MIXED,
    MB_ROUTING_PAN_ISOLATED,
    MB_TEMP_BASELINE_FALLBACK,
    MB_UNPARSEABLE_VALUE_STRIPPED,
    METADATA_KEYS,
    PLACEHOLDER_SENTINELS,
    PLACEHOLDER_TOKENS,
    BatchIngestOutcome,
    MicroBatchConflictError,
    RoutingDecision,
    SanitizedMessage,
    SeasonFramingReport,
)

if TYPE_CHECKING:
    from sugar_pan_feats.pipeline import SugarPanEngine


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def canonical_json(data: Any) -> str:
    return json.dumps(data, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def compact_ts(ts_iso: str) -> str:
    return str(ts_iso).replace(":", "").replace("-", "").replace("+", "").replace("Z", "").replace(".", "")


@dataclass
class PanStream:
    pan_id: str
    pan_type: str
    brix_band: str
    messages: list[SanitizedMessage] = field(default_factory=list)
    lab_assays: list[dict[str, Any]] = field(default_factory=list)


class PlaceholderSanitizer:
    """Normalize one raw cross-generation telemetry message.

    Empty placeholders / gateway sentinels / non-finite values are removed
    (with reason codes) instead of being coerced into fake measurements that
    would bias the Vavrinecz supersaturation calculation.  Missing purity and
    temperature are recovered from the pan-type/band policy baseline with an
    explicit fallback code; brix recovery remains the refractometer mux's job
    inside the existing frame entry.
    """

    def __init__(self, pan_type_baselines: dict[str, dict[str, dict[str, Any]]] | None = None) -> None:
        self.pan_type_baselines = pan_type_baselines or {}

    def _baseline_spec(self, pan_type: str, brix_band: str) -> dict[str, Any]:
        table = self.pan_type_baselines.get(pan_type) or {}
        return table.get(brix_band) or table.get("mid") or {}

    @staticmethod
    def _is_placeholder_token(value: Any) -> bool:
        if value is None:
            return True
        if isinstance(value, str):
            return value.strip().lower() in PLACEHOLDER_TOKENS
        return False

    def _coerce_measurement(self, key: str, value: Any, dropped: list[dict[str, str]]) -> Any:
        if value is None:
            dropped.append({"field": key, "raw": "null", "reason": MB_PLACEHOLDER_NULL_STRIPPED})
            return None
        if isinstance(value, str):
            token = value.strip()
            if token.lower() in PLACEHOLDER_TOKENS:
                dropped.append({"field": key, "raw": token[:32], "reason": MB_PLACEHOLDER_TOKEN_STRIPPED})
                return None
            try:
                return float(token)
            except ValueError:
                dropped.append({"field": key, "raw": token[:32], "reason": MB_UNPARSEABLE_VALUE_STRIPPED})
                return None
        if isinstance(value, bool):
            # bool is a valid flag elsewhere; measurement channels never are.
            return value
        if isinstance(value, (int, float)):
            fval = float(value)
            if fval != fval or fval in (float("inf"), float("-inf")):
                dropped.append({"field": key, "raw": str(value)[:32], "reason": MB_PLACEHOLDER_NONFINITE_STRIPPED})
                return None
            if fval in PLACEHOLDER_SENTINELS:
                dropped.append({"field": key, "raw": str(value)[:32], "reason": MB_PLACEHOLDER_SENTINEL_STRIPPED})
                return None
            return fval
        dropped.append({"field": key, "raw": str(value)[:32], "reason": MB_UNPARSEABLE_VALUE_STRIPPED})
        return None

    def sanitize(
        self,
        raw: dict[str, Any],
        *,
        default_generation: str,
        default_pan_id: str = "PAN-UNKNOWN",
        default_pan_type: str = "A_MASSECUITE",
        default_brix_band: str = "mid",
        batch_id: str = "",
    ) -> SanitizedMessage:
        event_ts = str(raw.get("event_ts") or raw.get("ts") or raw.get("timestamp") or "")
        if not event_ts:
            raise ValueError(f"Micro-batch message for pan {default_pan_id} missing 'event_ts'")
        event_epoch = parse_iso_utc(event_ts)

        pan_id = str(raw.get("pan_id") or default_pan_id)
        pan_type = str(raw.get("pan_type") or default_pan_type)
        brix_band = str(raw.get("brix_band") or default_brix_band or "mid")
        generation = str(raw.get("schema_generation") or raw.get("generation") or default_generation)
        if generation not in SCHEMA_GENERATIONS:
            raise ValueError(f"Unsupported schema_generation {generation!r} in micro-batch message")

        dropped: list[dict[str, str]] = []
        clean: dict[str, Any] = {}
        for key, value in raw.items():
            if key in METADATA_KEYS or key.startswith("_mb_"):
                continue
            coerced = self._coerce_measurement(key, value, dropped)
            if coerced is not None:
                clean[key] = coerced

        codes: list[str] = [d["reason"] for d in dropped]
        if generation != default_generation and default_generation in SCHEMA_GENERATIONS:
            codes.append(MB_CROSSGEN_PER_MESSAGE)

        baseline = self._baseline_spec(pan_type, brix_band)
        has_purity = any(clean.get(alias) is not None for alias in ("apparent_purity_pct", "purity_pct", "sucrose_pol"))
        if not has_purity and baseline.get("purity") is not None:
            clean["purity_pct"] = float(baseline["purity"])
            codes.append(MB_PURITY_BASELINE_FALLBACK)
        has_temp = any(clean.get(alias) is not None for alias in ("massecuite_temp_c", "temp_c", "temp_f"))
        if not has_temp and baseline.get("temp_c") is not None:
            clean["temp_c"] = float(baseline["temp_c"])
            codes.append(MB_TEMP_BASELINE_FALLBACK)

        explicit_id = raw.get("event_id") or raw.get("message_id")
        if explicit_id:
            event_key = f"{pan_id}::{explicit_id}"
        else:
            fingerprint_material = canonical_json(
                [pan_id, event_ts, generation, {k: clean[k] for k in sorted(clean)}]
            )
            event_key = f"{pan_id}::{sha256_text(fingerprint_material)[:24]}"

        # Row handed to the existing frame entry; underscore keys are ignored by
        # the bridge fingerprint and carry audit/sanitization provenance.
        row = dict(clean)
        row["event_ts"] = event_ts
        row["_schema_generation"] = generation
        row["_mb_event_key"] = event_key
        row["_mb_brix_band"] = brix_band
        row["_mb_codes"] = tuple(codes)
        row["_mb_dropped"] = dropped
        row["_mb_batch_id"] = batch_id

        return SanitizedMessage(
            event_key=event_key,
            pan_id=pan_id,
            pan_type=pan_type,
            brix_band=brix_band,
            generation=generation,
            event_ts=event_ts,
            event_epoch=event_epoch,
            clean=row,
            dropped=tuple(dropped),
            codes=tuple(codes),
            source_batch_id=batch_id,
        )


class MicroBatchFramerService:
    """Idempotent variable-length micro-batch intake -> pan reassembly ->
    deterministic canonical feature frames via the existing packer entry."""

    BUCKET_SIZE_DEFAULT = 512
    ISOLATION_FRAME_THRESHOLD = 8

    def __init__(self, engine: "SugarPanEngine") -> None:
        self.engine = engine
        self.store = engine.store
        self.sanitizer = PlaceholderSanitizer(engine.policy.get("pan_type_baselines", {}))
        self._lock = threading.RLock()

    # ------------------------------------------------------------------
    # Payload coercion and batch identity
    # ------------------------------------------------------------------

    @staticmethod
    def coerce_batches(payload: Any) -> list[dict[str, Any]]:
        if isinstance(payload, list):
            batches = payload
        elif isinstance(payload, dict):
            for key in ("batches", "micro_batches", "microbatches"):
                if isinstance(payload.get(key), list):
                    batches = list(payload[key])
                    break
            else:
                if isinstance(payload.get("messages"), list):
                    batches = [payload]
                else:
                    raise ValueError(
                        "Micro-batch payload must be a list of batches or an object with "
                        "'batches'/'micro_batches'/'messages'."
                    )
        else:
            raise ValueError("Micro-batch payload must be a JSON object or list")
        if not batches:
            return []
        normalized: list[dict[str, Any]] = []
        for idx, batch in enumerate(batches):
            if not isinstance(batch, dict):
                raise ValueError(f"Micro-batch at index {idx} must be an object")
            messages = batch.get("messages")
            if not isinstance(messages, list):
                raise ValueError(f"Micro-batch {batch.get('batch_id', idx)} missing 'messages' list")
            normalized.append(dict(batch))
        return normalized

    def batch_identity(self, batch: dict[str, Any], index: int) -> tuple[str, str]:
        content_hash = sha256_text(canonical_json(batch))
        batch_id = str(batch.get("batch_id") or batch.get("micro_batch_id") or f"MB-AUTO-{content_hash[:16]}")
        return batch_id, content_hash

    # ------------------------------------------------------------------
    # Ingestion (idempotent, retry-safe)
    # ------------------------------------------------------------------

    def ingest_batch(self, batch: dict[str, Any], index: int = 0) -> BatchIngestOutcome:
        with self._lock:
            batch_id, content_hash = self.batch_identity(batch, index)
            default_generation = str(batch.get("schema_generation") or "v3")
            default_pan_id = str(batch.get("pan_id") or "PAN-UNKNOWN")
            default_pan_type = str(batch.get("pan_type") or "A_MASSECUITE")
            default_brix_band = str(batch.get("brix_band") or "mid")

            sanitized: list[SanitizedMessage] = []
            for msg_index, raw_msg in enumerate(batch["messages"]):
                if not isinstance(raw_msg, dict):
                    raise ValueError(
                        f"Batch {batch_id} message #{msg_index} must be an object"
                    )
                sanitized.append(
                    self.sanitizer.sanitize(
                        raw_msg,
                        default_generation=default_generation,
                        default_pan_id=default_pan_id,
                        default_pan_type=default_pan_type,
                        default_brix_band=default_brix_band,
                        batch_id=batch_id,
                    )
                )

            pan_ids = tuple(sorted({m.pan_id for m in sanitized}))
            event_rows: list[tuple[Any, ...]] = []
            for msg in sanitized:
                event_rows.append(
                    (
                        msg.event_key,
                        msg.pan_id,
                        msg.pan_type,
                        msg.event_ts,
                        msg.event_epoch,
                        msg.generation,
                        batch_id,
                        sha256_text(canonical_json(msg.clean)),
                        json.dumps(msg.clean, ensure_ascii=False, separators=(",", ":")),
                    )
                )

            payload_json = json.dumps(
                {"batch_id": batch_id, "content_hash": content_hash, "messages": batch["messages"]},
                ensure_ascii=False,
                separators=(",", ":"),
            )
            result = self.store.microbatch_ingest_batch(
                batch_id=batch_id,
                content_hash=content_hash,
                payload_json=payload_json,
                message_count=len(sanitized),
                pan_count=len(pan_ids),
                now_iso=utc_now_iso(),
                event_rows=event_rows,
            )

            if result["status"] == "conflict":
                raise MicroBatchConflictError(batch_id, result["existing_hash"], content_hash)

            duplicate = result["status"] == "duplicate_same"
            codes = [MB_BATCH_DUPLICATE_REPLAY if duplicate else MB_BATCH_ACCEPTED]
            if result["duplicate_event_count"]:
                codes.append(MB_EVENT_DEDUPED)
            return BatchIngestOutcome(
                batch_id=batch_id,
                content_hash=content_hash,
                duplicate=duplicate,
                message_count=len(sanitized),
                new_event_count=int(result["new_event_count"]),
                duplicate_event_count=int(result["duplicate_event_count"]),
                pan_ids=pan_ids,
                replay_count=int(result["replay_count"]),
                codes=tuple(codes),
            )

    def ingest_batches(self, batches: list[dict[str, Any]]) -> list[BatchIngestOutcome]:
        return [self.ingest_batch(batch, idx) for idx, batch in enumerate(batches)]

    # ------------------------------------------------------------------
    # Per-pan reassembly (partition / arrival-order independent)
    # ------------------------------------------------------------------

    def load_streams(self, lab_assays: list[dict[str, Any]] | None = None) -> dict[str, PanStream]:
        rows = self.store.micro_events_all()
        streams: dict[str, PanStream] = {}
        for row in rows:
            pan_id = str(row["pan_id"])
            stream = streams.get(pan_id)
            if stream is None:
                stream = PanStream(
                    pan_id=pan_id,
                    pan_type=str(row["pan_type"]),
                    brix_band="mid",
                )
                streams[pan_id] = stream
            clean = json.loads(str(row["payload_json"]))
            msg = SanitizedMessage(
                event_key=str(row["event_key"]),
                pan_id=pan_id,
                pan_type=str(row["pan_type"]),
                brix_band=clean.get("_mb_brix_band", "mid") if isinstance(clean, dict) else "mid",
                generation=str(row["generation"]),
                event_ts=str(row["event_ts"]),
                event_epoch=float(row["event_epoch"]),
                clean=clean,
                source_batch_id=str(row["batch_id"]),
            )
            stream.messages.append(msg)
            # Pan type/band are routing metadata: keep the first valid declaration.
            if stream.pan_type not in ALLOWED_PAN_TYPES and msg.pan_type in ALLOWED_PAN_TYPES:
                stream.pan_type = msg.pan_type
        for stream in streams.values():
            stream.messages.sort(key=lambda m: (m.event_epoch, m.event_key))
            bands = [m.brix_band for m in stream.messages if m.brix_band]
            if bands:
                stream.brix_band = max(set(bands), key=bands.count)

        for assay in lab_assays or []:
            pan_id = str(assay.get("pan_id") or "")
            if pan_id in streams:
                streams[pan_id].lab_assays.append(dict(assay))
        return streams

    # ------------------------------------------------------------------
    # Deterministic canonical frame planning
    # ------------------------------------------------------------------

    @staticmethod
    def _cutoff_iso(epoch: float) -> str:
        return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    def plan_frame_specs(
        self,
        streams: dict[str, PanStream],
        *,
        window_seconds: int | None = None,
        checkpoint_cadence_seconds: int | None = None,
    ) -> list[dict[str, Any]]:
        policy_window = int(self.engine.policy.get("window_seconds", 900))
        win = int(window_seconds or policy_window)
        specs: list[dict[str, Any]] = []
        for pan_id in sorted(streams):
            stream = streams[pan_id]
            if not stream.messages:
                continue
            pan_type = stream.pan_type if stream.pan_type in ALLOWED_PAN_TYPES else "A_MASSECUITE"
            epochs = [m.event_epoch for m in stream.messages]
            first_epoch, last_epoch = min(epochs), max(epochs)

            if checkpoint_cadence_seconds:
                cadence = int(checkpoint_cadence_seconds)
                cutoff_epochs: list[float] = []
                boundary = first_epoch + cadence
                while boundary <= last_epoch + 1e-9:
                    cutoff_epochs.append(boundary)
                    boundary += cadence
                if not cutoff_epochs or cutoff_epochs[-1] < last_epoch - 1e-9:
                    cutoff_epochs.append(last_epoch)
            else:
                # Single canonical pan-run frame: expand the guard window so the
                # whole continuous run is retained (the single-pan baseline).
                win = max(win, int(last_epoch - first_epoch) + 60)
                cutoff_epochs = [last_epoch]

            for cutoff_epoch in cutoff_epochs:
                cutoff_ts = self._cutoff_iso(cutoff_epoch) if checkpoint_cadence_seconds else (
                    stream.messages[-1].event_ts
                )
                selected = [
                    m for m in stream.messages
                    if m.event_epoch <= cutoff_epoch + 1e-9
                    and m.event_epoch >= cutoff_epoch - win - 1e-9
                ]
                if not selected:
                    continue
                generations = [m.generation for m in selected]
                frame_generation = max(set(generations), key=generations.count)
                frame_id = f"FRM-MB-{pan_id}-{compact_ts(cutoff_ts)}"
                telemetry = [dict(m.clean) for m in selected]
                specs.append(
                    {
                        "frame_id": frame_id,
                        "pan_id": pan_id,
                        "pan_type": pan_type,
                        "brix_band": stream.brix_band,
                        "frame_cutoff_ts": cutoff_ts,
                        "schema_generation": frame_generation,
                        "window_seconds": win,
                        "telemetry": telemetry,
                        "lab_assays": list(stream.lab_assays),
                        "_mb_batch_ids": sorted({m.source_batch_id for m in selected if m.source_batch_id}),
                    }
                )
        return specs

    def adjudicate_routing(
        self,
        frame_count: int,
        lengths: list[int],
        requested: str = "auto",
        bucket_size: int = BUCKET_SIZE_DEFAULT,
    ) -> RoutingDecision:
        if requested not in ("auto", "mixed", "pan_isolated"):
            raise ValueError(f"Unknown routing mode {requested!r}")
        max_len = max(lengths) if lengths else 0
        reasons: list[str] = []
        if requested == "pan_isolated":
            effective = MB_ROUTING_PAN_ISOLATED
            bucket_count = frame_count
            reasons.append("operator requested pan-area isolation; one existing entry call per pan-frame")
        elif requested == "mixed":
            effective = MB_ROUTING_MIXED
            bucket_count = max(1, (frame_count + bucket_size - 1) // bucket_size) if frame_count else 0
            reasons.append("operator requested mixed-batch throughput; length-masked per-sample scoring is batch invariant")
        else:
            if frame_count <= self.ISOLATION_FRAME_THRESHOLD:
                effective = MB_ROUTING_PAN_ISOLATED
                bucket_count = frame_count
                reasons.append(
                    f"frame_count={frame_count} <= isolation threshold {self.ISOLATION_FRAME_THRESHOLD}; "
                    "per-pan solo avoids cross-pan scheduling overhead at tiny scale"
                )
            else:
                effective = MB_ROUTING_MIXED
                bucket_count = max(1, (frame_count + bucket_size - 1) // bucket_size)
                reasons.append(
                    f"frame_count={frame_count} > threshold {self.ISOLATION_FRAME_THRESHOLD}; "
                    "mixed length-bucketed packing amortizes entry/contract/audit overhead while valid masks "
                    "and locked per-channel stats guarantee identical per-frame results"
                )
        if max_len > 64:
            reasons.append(
                f"max_seq_len={max_len} stays compact because padding never reaches the score core"
            )
        return RoutingDecision(
            requested=requested,
            effective=effective,
            bucket_size=bucket_size if effective == MB_ROUTING_MIXED else 1,
            bucket_count=bucket_count,
            frame_count=frame_count,
            reasons=tuple(reasons),
        )

    # ------------------------------------------------------------------
    # Season framing (the verifiable deliverable entry)
    # ------------------------------------------------------------------

    def _code_counts_from_events(self) -> tuple[dict[str, int], int]:
        counts: dict[str, int] = {}
        stripped = 0
        for row in self.store.micro_events_all():
            try:
                clean = json.loads(str(row["payload_json"]))
            except json.JSONDecodeError:
                continue
            for code in clean.get("_mb_codes", ()) or ():
                counts[str(code)] = counts.get(str(code), 0) + 1
            dropped = clean.get("_mb_dropped", ()) or ()
            stripped += len(dropped)
        return counts, stripped

    def _frame_digest(self, result: dict[str, Any]) -> str:
        material = canonical_json(
            {
                "frame_id": result.get("frame_id"),
                "pan_id": result.get("pan_id"),
                "features": (result.get("bridged_v3") or {}).get("features", {}),
                "prediction": result.get("prediction", {}),
            }
        )
        return sha256_text(material)

    def frame_planned_specs(
        self,
        specs: list[dict[str, Any]],
        *,
        routing: str = "auto",
        kernel: str = "compact",
        bulk_audit: bool = True,
        bucket_size: int = BUCKET_SIZE_DEFAULT,
    ) -> dict[str, Any]:
        """Run the routing-adjudicated framing phase over deterministic specs.

        Registry-cached frames are replayed without touching the audit chain;
        fresh frames go through the existing ``process_frames`` packing entry
        either one-pan-at-a-time (isolation) or in length-bucketed mixed batches.
        """
        frame_started = time.perf_counter()
        lengths = [len(s["telemetry"]) for s in specs]
        decision = self.adjudicate_routing(len(specs), lengths, routing, bucket_size)

        registry_rows = self.store.frame_registry_get_many([s["frame_id"] for s in specs])
        cached_results: dict[str, dict[str, Any]] = {}
        fresh_specs: list[dict[str, Any]] = []
        for spec in specs:
            registry_row = registry_rows.get(spec["frame_id"])
            if registry_row is not None:
                cached_results[spec["frame_id"]] = json.loads(str(registry_row["result_json"]))
            else:
                fresh_specs.append(spec)

        fresh_results: dict[str, dict[str, Any]] = {}
        if decision.effective == MB_ROUTING_PAN_ISOLATED:
            for spec in fresh_specs:
                res = self.engine.process_frames([spec], kernel=kernel)
                result = res["results"][0]
                fresh_results[spec["frame_id"]] = result
                self._register_frame(spec, result)
        else:
            for start in range(0, len(fresh_specs), decision.bucket_size):
                bucket = fresh_specs[start:start + decision.bucket_size]
                res = self.engine.process_frames(
                    bucket,
                    kernel=kernel,
                    audit_batch=bulk_audit,
                )
                registry_batch: list[tuple[Any, ...]] = []
                for spec, result in zip(bucket, res["results"]):
                    fresh_results[spec["frame_id"]] = result
                    registry_batch.append(self._registry_row(spec, result))
                self.store.frame_registry_upsert_many(registry_batch)

        frames: list[dict[str, Any]] = []
        for spec in specs:
            fid = spec["frame_id"]
            if fid in fresh_results:
                frames.append(fresh_results[fid])
            else:
                frames.append(cached_results[fid])
        return {
            "frames": frames,
            "routing_decision": decision.to_dict(),
            "frames_fresh": len(fresh_specs),
            "frames_replayed": len(specs) - len(fresh_specs),
            "elapsed_sec": time.perf_counter() - frame_started,
        }

    def frame_season(
        self,
        payload: Any,
        *,
        routing: str = "auto",
        kernel: str = "compact",
        bulk_audit: bool = True,
        bucket_size: int = BUCKET_SIZE_DEFAULT,
        window_seconds: int | None = None,
        checkpoint_cadence_seconds: int | None = None,
        lab_assays: list[dict[str, Any]] | None = None,
    ) -> SeasonFramingReport:
        started = time.perf_counter()
        raw_batches = self.coerce_batches(payload)
        input_digest = sha256_text(canonical_json(raw_batches))

        if lab_assays is None and isinstance(payload, dict):
            lab_assays = list(payload.get("lab_assays") or [])
        embedded_assays = [
            assay
            for batch in raw_batches
            for assay in (batch.get("lab_assays") or [])
            if isinstance(assay, dict)
        ]
        if embedded_assays:
            lab_assays = list(lab_assays or []) + embedded_assays

        outcomes = self.ingest_batches(raw_batches)
        ingest_elapsed = time.perf_counter() - started

        code_counts, placeholder_stripped = self._code_counts_from_events()
        streams = self.load_streams(lab_assays)
        specs = self.plan_frame_specs(
            streams,
            window_seconds=window_seconds,
            checkpoint_cadence_seconds=checkpoint_cadence_seconds,
        )

        framed = self.frame_planned_specs(
            specs,
            routing=routing,
            kernel=kernel,
            bulk_audit=bulk_audit,
            bucket_size=bucket_size,
        )
        frames = framed["frames"]
        decision_dict = framed["routing_decision"]
        frames_fresh = framed["frames_fresh"]
        frames_replayed = framed["frames_replayed"]
        framing_elapsed = framed["elapsed_sec"]

        audit_verification = self.engine.feat_audit.verify_chain(raise_on_tamper=False)
        report = SeasonFramingReport(
            batch_count=len(outcomes),
            batch_duplicate_count=sum(1 for o in outcomes if o.duplicate),
            batch_replay_total=sum(o.replay_count for o in outcomes),
            message_count=sum(o.message_count for o in outcomes),
            event_new_count=sum(o.new_event_count for o in outcomes),
            event_dedup_count=sum(o.duplicate_event_count for o in outcomes),
            pan_count=len(streams),
            frame_count=len(specs),
            frames_fresh=frames_fresh,
            frames_replayed=frames_replayed,
            placeholder_stripped=placeholder_stripped,
            code_counts=code_counts,
            routing=decision_dict,
            ingest_outcomes=[o.to_dict() for o in outcomes],
            frames=frames,
            audit_verification=audit_verification.to_dict(),
            storage=self.engine.store.storage_status(),
            elapsed_sec=time.perf_counter() - started,
            framing_elapsed_sec=framing_elapsed,
            input_digest=input_digest,
        )
        report.throughput_frames_per_sec = report.frame_count / max(1e-9, report.elapsed_sec)
        # Keep the ingest timing available to benchmark callers via a private attr.
        report.__dict__["ingest_elapsed_sec"] = round(ingest_elapsed, 6)
        return report

    def _registry_row(self, spec: dict[str, Any], result: dict[str, Any]) -> tuple[Any, ...]:
        frame_digest = self._frame_digest(result)
        batch_ids = json.dumps(spec.get("_mb_batch_ids", []), ensure_ascii=False)
        return (
            spec["frame_id"],
            str(spec["pan_id"]),
            str(spec["frame_cutoff_ts"]),
            frame_digest,
            canonical_json(result),
            result.get("audit_seq_no"),
            result.get("audit_record_hash"),
            batch_ids,
            utc_now_iso(),
        )

    def _register_frame(self, spec: dict[str, Any], result: dict[str, Any]) -> None:
        row = self._registry_row(spec, result)
        self.store.frame_registry_upsert(
            frame_id=row[0],
            pan_id=row[1],
            cutoff_ts=row[2],
            frame_digest=row[3],
            result_json=row[4],
            audit_seq_no=row[5],
            audit_record_hash=row[6],
            batch_ids_json=row[7],
            now_iso=row[8],
        )

    # ------------------------------------------------------------------
    # Cross-partition / continuous-baseline comparison
    # ------------------------------------------------------------------

    @staticmethod
    def compare_frame_maps(
        left: list[dict[str, Any]],
        right: list[dict[str, Any]],
        *,
        tol: float = 1e-6,
    ) -> dict[str, Any]:
        left_by_id = {str(f["frame_id"]): f for f in left}
        right_by_id = {str(f["frame_id"]): f for f in right}
        missing_left = sorted(set(right_by_id) - set(left_by_id))
        missing_right = sorted(set(left_by_id) - set(right_by_id))
        max_prob_diff = 0.0
        max_logit_diff = 0.0
        action_mismatches: list[str] = []
        feature_mismatches: list[str] = []
        compared = 0
        for fid in sorted(set(left_by_id) & set(right_by_id)):
            a = left_by_id[fid]["prediction"]
            b = right_by_id[fid]["prediction"]
            compared += 1
            if a["recommended_action"] != b["recommended_action"]:
                action_mismatches.append(fid)
            for cls in a["calibrated_probs"]:
                max_prob_diff = max(
                    max_prob_diff,
                    abs(float(a["calibrated_probs"][cls]) - float(b["calibrated_probs"].get(cls, 0.0))),
                )
            for i in range(3):
                max_logit_diff = max(
                    max_logit_diff,
                    abs(float(a["raw_logits"][i]) - float(b["raw_logits"][i])),
                )
            fa = (left_by_id[fid].get("bridged_v3") or {}).get("features", {})
            fb = (right_by_id[fid].get("bridged_v3") or {}).get("features", {})
            for key in set(fa) | set(fb):
                if abs(float(fa.get(key, 0.0)) - float(fb.get(key, 0.0))) > tol:
                    feature_mismatches.append(f"{fid}:{key}")
        matched = (
            not missing_left
            and not missing_right
            and not action_mismatches
            and not feature_mismatches
            and max_prob_diff <= tol
            and max_logit_diff <= tol
        )
        return {
            "matched": matched,
            "compared_frames": compared,
            "missing_in_left": missing_left,
            "missing_in_right": missing_right,
            "action_mismatches": action_mismatches,
            "feature_mismatches": feature_mismatches[:20],
            "max_prob_abs_diff": max_prob_diff,
            "max_logit_abs_diff": max_logit_diff,
            "tolerance": tol,
        }
