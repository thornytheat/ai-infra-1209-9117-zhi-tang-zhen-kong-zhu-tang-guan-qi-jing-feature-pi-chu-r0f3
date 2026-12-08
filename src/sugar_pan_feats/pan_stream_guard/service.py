from __future__ import annotations

from typing import Any

from .contracts import (
    ALLOWED_PAN_TYPES,
    FUTURE_LAB_FIELDS,
    PIT_CLEAN,
    PIT_EMBEDDED_LAB_STRIPPED,
    PIT_EMPTY_TELEMETRY,
    PIT_FUTURE_LAB_REJECTED,
    PIT_FUTURE_TELEMETRY_DROPPED,
    PIT_OUT_OF_WINDOW_DROPPED,
    GuardedFeatureFrame,
    LabAssayRecord,
    PanTelemetryEvent,
    StreamGuardSummary,
    TimeLeakViolation,
    parse_iso_utc,
)


class PanStreamGuardService:
    """Point-in-time feature assembly guard rejecting future telemetry and delayed lab assays."""

    def __init__(self, default_window_seconds: int = 900) -> None:
        if default_window_seconds <= 0:
            raise ValueError("default_window_seconds must be positive")
        self.default_window_seconds = default_window_seconds

    @staticmethod
    def _coerce_telemetry_event(raw: PanTelemetryEvent | dict[str, Any]) -> PanTelemetryEvent:
        if isinstance(raw, PanTelemetryEvent):
            return raw
        event_ts = raw.get("event_ts")
        if not event_ts:
            raise ValueError("Telemetry event missing required 'event_ts'")
        payload = {k: v for k, v in raw.items() if k != "event_ts"}
        return PanTelemetryEvent(
            event_ts=str(event_ts),
            payload=payload,
            source_id=str(raw.get("source_id", "pan_plc")),
        )

    @staticmethod
    def _coerce_lab_assay(raw: LabAssayRecord | dict[str, Any], index: int) -> LabAssayRecord:
        if isinstance(raw, LabAssayRecord):
            return raw
        sample_ts = raw.get("sample_ts")
        available_ts = raw.get("available_ts")
        if not sample_ts or not available_ts:
            raise ValueError("Lab assay requires both 'sample_ts' and 'available_ts'")
        return LabAssayRecord(
            assay_id=str(raw.get("assay_id", f"assay_{index}")),
            sample_ts=str(sample_ts),
            available_ts=str(available_ts),
            apparent_purity_pct=float(raw.get("apparent_purity_pct", 82.0)),
            false_grain_lab_score=(
                float(raw["false_grain_lab_score"])
                if raw.get("false_grain_lab_score") is not None
                else None
            ),
            centrifuge_yield_pct=(
                float(raw["centrifuge_yield_pct"])
                if raw.get("centrifuge_yield_pct") is not None
                else None
            ),
            strike_purity_lab=(
                float(raw["strike_purity_lab"])
                if raw.get("strike_purity_lab") is not None
                else None
            ),
            crystal_cv_lab=(
                float(raw["crystal_cv_lab"])
                if raw.get("crystal_cv_lab") is not None
                else None
            ),
        )

    def _sanitize_telemetry_payload(
        self,
        payload: dict[str, Any],
        event_id: str,
        cutoff_epoch: float,
        event_epoch: float,
        violations: list[TimeLeakViolation],
    ) -> tuple[dict[str, Any], int]:
        cleaned: dict[str, Any] = {}
        stripped_count = 0
        for key, value in payload.items():
            if key in FUTURE_LAB_FIELDS:
                stripped_count += 1
                violations.append(
                    TimeLeakViolation(
                        record_id=event_id,
                        record_kind="telemetry_embedded_lab",
                        reason_code=PIT_EMBEDDED_LAB_STRIPPED,
                        cutoff_epoch=cutoff_epoch,
                        observed_epoch=event_epoch,
                        detail=f"Stripped unverified embedded lab field '{key}' from online telemetry",
                    )
                )
                continue
            cleaned[key] = value
        cleaned["_event_epoch"] = event_epoch
        return cleaned, stripped_count

    def _filter_telemetry(
        self,
        events: list[PanTelemetryEvent | dict[str, Any]],
        cutoff_epoch: float,
        window_seconds: int,
        violations: list[TimeLeakViolation],
    ) -> tuple[list[dict[str, Any]], int, int]:
        window_start = cutoff_epoch - float(window_seconds)
        accepted_pairs: list[tuple[float, dict[str, Any]]] = []
        rejected_count = 0
        stripped_total = 0

        for idx, raw_event in enumerate(events):
            ev = self._coerce_telemetry_event(raw_event)
            ev_epoch = parse_iso_utc(ev.event_ts)
            ev_id = f"{ev.source_id}#{idx}"
            if ev_epoch > cutoff_epoch:
                rejected_count += 1
                violations.append(
                    TimeLeakViolation(
                        record_id=ev_id,
                        record_kind="telemetry",
                        reason_code=PIT_FUTURE_TELEMETRY_DROPPED,
                        cutoff_epoch=cutoff_epoch,
                        observed_epoch=ev_epoch,
                        detail=f"Telemetry timestamp {ev.event_ts} exceeds frame cutoff",
                    )
                )
                continue
            if ev_epoch < window_start:
                rejected_count += 1
                violations.append(
                    TimeLeakViolation(
                        record_id=ev_id,
                        record_kind="telemetry",
                        reason_code=PIT_OUT_OF_WINDOW_DROPPED,
                        cutoff_epoch=cutoff_epoch,
                        observed_epoch=ev_epoch,
                        detail=f"Telemetry timestamp {ev.event_ts} predates lookback window",
                    )
                )
                continue
            cleaned, stripped = self._sanitize_telemetry_payload(
                ev.payload, ev_id, cutoff_epoch, ev_epoch, violations
            )
            stripped_total += stripped
            cleaned["event_ts"] = ev.event_ts
            accepted_pairs.append((ev_epoch, cleaned))

        accepted_pairs.sort(key=lambda item: item[0])
        return [item[1] for item in accepted_pairs], rejected_count, stripped_total

    def _filter_lab_assays(
        self,
        assays: list[LabAssayRecord | dict[str, Any]],
        cutoff_epoch: float,
        violations: list[TimeLeakViolation],
    ) -> tuple[list[LabAssayRecord], int]:
        accepted: list[tuple[float, LabAssayRecord]] = []
        rejected_count = 0

        for idx, raw_assay in enumerate(assays):
            assay = self._coerce_lab_assay(raw_assay, idx)
            sample_epoch = parse_iso_utc(assay.sample_ts)
            avail_epoch = parse_iso_utc(assay.available_ts)
            if avail_epoch > cutoff_epoch or sample_epoch > cutoff_epoch:
                rejected_count += 1
                violations.append(
                    TimeLeakViolation(
                        record_id=assay.assay_id,
                        record_kind="lab_assay",
                        reason_code=PIT_FUTURE_LAB_REJECTED,
                        cutoff_epoch=cutoff_epoch,
                        observed_epoch=max(avail_epoch, sample_epoch),
                        detail=(
                            f"Rejected assay {assay.assay_id} (sample={assay.sample_ts}, "
                            f"available={assay.available_ts}) beyond cutoff"
                        ),
                    )
                )
                continue
            accepted.append((avail_epoch, assay))

        accepted.sort(key=lambda item: item[0])
        return [item[1] for item in accepted], rejected_count

    @staticmethod
    def _mean_or_none(values: list[float]) -> float | None:
        if not values:
            return None
        return round(sum(values) / len(values), 6)

    def assemble_frame(
        self,
        frame_id: str,
        pan_id: str,
        pan_type: str,
        frame_cutoff_ts: str,
        telemetry_events: list[PanTelemetryEvent | dict[str, Any]],
        lab_assays: list[LabAssayRecord | dict[str, Any]] | None = None,
        brix_band: str = "mid",
        schema_generation: str = "v3",
        window_seconds: int | None = None,
    ) -> GuardedFeatureFrame:
        if pan_type not in ALLOWED_PAN_TYPES:
            raise ValueError(f"Unsupported pan_type '{pan_type}'; expected one of {ALLOWED_PAN_TYPES}")
        cutoff_epoch = parse_iso_utc(frame_cutoff_ts)
        win_sec = window_seconds if window_seconds is not None else self.default_window_seconds
        if win_sec <= 0:
            raise ValueError("window_seconds must be positive")

        violations: list[TimeLeakViolation] = []
        valid_telemetry, rejected_tel, stripped_embedded = self._filter_telemetry(
            telemetry_events, cutoff_epoch, win_sec, violations
        )
        valid_assays, rejected_assays = self._filter_lab_assays(
            lab_assays or [], cutoff_epoch, violations
        )

        latest_telemetry = dict(valid_telemetry[-1]) if valid_telemetry else {}

        fg_vals = [a.false_grain_lab_score for a in valid_assays if a.false_grain_lab_score is not None]
        cy_vals = [a.centrifuge_yield_pct for a in valid_assays if a.centrifuge_yield_pct is not None]
        purity_vals = [a.apparent_purity_pct for a in valid_assays]

        hist_fg = self._mean_or_none(fg_vals)
        hist_cy = self._mean_or_none(cy_vals)
        hist_purity = round(valid_assays[-1].apparent_purity_pct, 4) if purity_vals else None

        codes: list[str] = []
        if not valid_telemetry:
            codes.append(PIT_EMPTY_TELEMETRY)
        if rejected_assays > 0:
            codes.append(PIT_FUTURE_LAB_REJECTED)
        if rejected_tel > 0:
            codes.append(PIT_FUTURE_TELEMETRY_DROPPED)
        if stripped_embedded > 0:
            codes.append(PIT_EMBEDDED_LAB_STRIPPED)
        if not codes:
            codes.append(PIT_CLEAN)

        summary = StreamGuardSummary(
            accepted_telemetry_count=len(valid_telemetry),
            rejected_telemetry_count=rejected_tel,
            accepted_assay_count=len(valid_assays),
            rejected_assay_count=rejected_assays,
            stripped_embedded_lab_count=stripped_embedded,
            status_codes=tuple(codes),
        )

        return GuardedFeatureFrame(
            frame_id=frame_id,
            pan_id=pan_id,
            pan_type=pan_type,
            brix_band=brix_band,
            frame_cutoff_ts=frame_cutoff_ts,
            cutoff_epoch=cutoff_epoch,
            schema_generation=schema_generation,
            valid_telemetry=valid_telemetry,
            latest_telemetry=latest_telemetry,
            historical_assays=valid_assays,
            historical_false_grain_avg=hist_fg,
            historical_centrifuge_yield_avg=hist_cy,
            historical_purity_pct=hist_purity,
            violations=violations,
            summary=summary,
        )

    def verify_future_label_isolation(
        self,
        frame_spec: dict[str, Any],
        mutated_future_assays: list[dict[str, Any]],
    ) -> dict[str, Any]:
        """Verify that appending or mutating future-dated lab labels yields byte-identical features."""
        base_frame = self.assemble_frame(
            frame_id=str(frame_spec["frame_id"]),
            pan_id=str(frame_spec["pan_id"]),
            pan_type=str(frame_spec["pan_type"]),
            frame_cutoff_ts=str(frame_spec["frame_cutoff_ts"]),
            telemetry_events=list(frame_spec.get("telemetry", [])),
            lab_assays=list(frame_spec.get("lab_assays", [])),
            brix_band=str(frame_spec.get("brix_band", "mid")),
            schema_generation=str(frame_spec.get("schema_generation", "v3")),
        )
        mutated_frame = self.assemble_frame(
            frame_id=str(frame_spec["frame_id"]),
            pan_id=str(frame_spec["pan_id"]),
            pan_type=str(frame_spec["pan_type"]),
            frame_cutoff_ts=str(frame_spec["frame_cutoff_ts"]),
            telemetry_events=list(frame_spec.get("telemetry", [])),
            lab_assays=list(frame_spec.get("lab_assays", [])) + mutated_future_assays,
            brix_band=str(frame_spec.get("brix_band", "mid")),
            schema_generation=str(frame_spec.get("schema_generation", "v3")),
        )
        identical = (
            base_frame.valid_telemetry == mutated_frame.valid_telemetry
            and base_frame.historical_false_grain_avg == mutated_frame.historical_false_grain_avg
            and base_frame.historical_centrifuge_yield_avg == mutated_frame.historical_centrifuge_yield_avg
            and base_frame.historical_purity_pct == mutated_frame.historical_purity_pct
        )
        return {
            "isolated": identical,
            "base_assay_count": len(base_frame.historical_assays),
            "mutated_rejected_count": mutated_frame.summary.rejected_assay_count if mutated_frame.summary else 0,
        }
