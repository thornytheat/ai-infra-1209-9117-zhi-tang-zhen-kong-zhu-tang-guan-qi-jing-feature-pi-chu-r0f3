from __future__ import annotations

import threading
from statistics import median
from typing import Any

from .contracts import (
    BRIX_MAX,
    BRIX_MIN,
    DEFAULT_MAX_HEARTBEAT_AGE_SEC,
    EMERGENCY_SAFE_BRIX_FLOOR,
    REFRACT_DROPOUT_ZERO,
    REFRACT_LIVE_OK,
    REFRACT_SENSOR_FLAGGED_FOULED,
    REFRACT_SPIKE_OUT_OF_RANGE,
    REFRACT_STALE_HEARTBEAT,
    REFRACT_TIER2_WINDOW_RECOVERY,
    REFRACT_TIER3_BASELINE_FALLBACK,
    REFRACT_TIER4_EMERGENCY_FLOOR,
    TIER_1_LIVE,
    TIER_2_RECENT_WINDOW,
    TIER_3_PAN_BASELINE,
    TIER_4_GLOBAL_SAFE_FLOOR,
    FallbackResolution,
    MuxConfigSnapshot,
    PanBaselineEntry,
    SensorReading,
)


class RefractOutageMuxService:
    """3-tier online fallback multiplexer for inline Brix refractometer dropouts."""

    def __init__(
        self,
        baselines_by_pan_type: dict[str, dict[str, dict[str, Any]]] | None = None,
        initial_config_hash: str = "seed-v1",
        brix_min: float = BRIX_MIN,
        brix_max: float = BRIX_MAX,
        max_heartbeat_age_sec: float = DEFAULT_MAX_HEARTBEAT_AGE_SEC,
    ) -> None:
        self._lock = threading.RLock()
        self._config_hash = initial_config_hash
        self._brix_min = float(brix_min)
        self._brix_max = float(brix_max)
        self._max_heartbeat_age_sec = float(max_heartbeat_age_sec)
        self._baselines: dict[str, dict[str, dict[str, Any]]] = {}
        self._baseline_cache: dict[tuple[str, str, str], PanBaselineEntry] = {}
        self._invalidations = 0
        if baselines_by_pan_type:
            self.load_baselines(baselines_by_pan_type, initial_config_hash)

    def load_baselines(
        self, baselines_by_pan_type: dict[str, dict[str, dict[str, Any]]], config_hash: str
    ) -> None:
        with self._lock:
            self._baselines = {
                pt: {band: dict(spec) for band, spec in bands.items()}
                for pt, bands in baselines_by_pan_type.items()
            }
            self._baseline_cache.clear()
            self._config_hash = config_hash

    def update_policy_bounds(
        self,
        new_config_hash: str,
        brix_min: float | None = None,
        brix_max: float | None = None,
        max_heartbeat_age_sec: float | None = None,
        updated_baselines: dict[str, dict[str, dict[str, Any]]] | None = None,
    ) -> int:
        with self._lock:
            evicted = len(self._baseline_cache)
            self._baseline_cache.clear()
            if brix_min is not None:
                self._brix_min = float(brix_min)
            if brix_max is not None:
                self._brix_max = float(brix_max)
            if max_heartbeat_age_sec is not None:
                self._max_heartbeat_age_sec = float(max_heartbeat_age_sec)
            if updated_baselines is not None:
                self._baselines = {
                    pt: {band: dict(spec) for band, spec in bands.items()}
                    for pt, bands in updated_baselines.items()
                }
            self._config_hash = new_config_hash
            self._invalidations += 1
            return evicted

    def on_config_invalidated(
        self,
        old_hash: str,
        new_hash: str,
        updated_baselines: dict[str, dict[str, dict[str, Any]]] | None = None,
    ) -> int:
        """Clear cached pan-type baselines associated with previous config_hash editions."""
        return self.update_policy_bounds(
            new_config_hash=new_hash,
            updated_baselines=updated_baselines,
        )

    def snapshot(self) -> MuxConfigSnapshot:
        with self._lock:
            return MuxConfigSnapshot(
                config_hash=self._config_hash,
                brix_min=self._brix_min,
                brix_max=self._brix_max,
                max_heartbeat_age_sec=self._max_heartbeat_age_sec,
                cache_entries=len(self._baseline_cache),
                invalidations=self._invalidations,
            )

    @staticmethod
    def _extract_brix(raw: dict[str, Any]) -> float | None:
        for key in ("massecuite_brix_bx", "brix_pct", "brix_raw", "brix_bx"):
            if raw.get(key) is not None:
                return float(raw[key])
        if raw.get("refract_index") is not None:
            nd = float(raw["refract_index"])
            if nd <= 0.0:
                return 0.0
            return round(573.2 * (nd - 1.33299), 4)
        return None

    @staticmethod
    def _extract_conductivity(raw: dict[str, Any]) -> float | None:
        if raw.get("conductivity_ms_cm") is not None:
            return float(raw["conductivity_ms_cm"])
        if raw.get("cond_ms") is not None:
            return float(raw["cond_ms"])
        if raw.get("cond_us_cm") is not None:
            return float(raw["cond_us_cm"]) / 1000.0
        return None

    def _diagnose_live_reading(self, reading: SensorReading | dict[str, Any] | None) -> tuple[float | None, list[str]]:
        if reading is None:
            return None, [REFRACT_DROPOUT_ZERO]

        if isinstance(reading, SensorReading):
            brix_val = reading.brix_bx
            refract_ok = reading.refract_ok
            hb_age = reading.heartbeat_age_sec
        else:
            brix_val = self._extract_brix(reading)
            refract_ok = bool(reading.get("refract_ok", True))
            hb_age = float(reading.get("heartbeat_age_sec", 0.0))

        reasons: list[str] = []
        if not refract_ok:
            reasons.append(REFRACT_SENSOR_FLAGGED_FOULED)
        if hb_age > self._max_heartbeat_age_sec:
            reasons.append(REFRACT_STALE_HEARTBEAT)
        if brix_val is None or brix_val <= 0.0:
            reasons.append(REFRACT_DROPOUT_ZERO)
        elif brix_val < self._brix_min or brix_val > self._brix_max:
            reasons.append(REFRACT_SPIKE_OUT_OF_RANGE)

        if reasons:
            return None, reasons
        return float(brix_val), [REFRACT_LIVE_OK]

    def _resolve_from_recent_window(
        self,
        recent_telemetry: list[dict[str, Any]],
        current_cond: float | None,
    ) -> tuple[float | None, int]:
        valid_pairs: list[tuple[float, float | None]] = []
        for item in recent_telemetry:
            brix_val, codes = self._diagnose_live_reading(item)
            if brix_val is not None and codes == [REFRACT_LIVE_OK]:
                valid_pairs.append((brix_val, self._extract_conductivity(item)))

        if not valid_pairs:
            return None, 0

        recent_brix = [p[0] for p in valid_pairs[-5:]]
        base_est = float(median(recent_brix))

        # Apply slight conductivity-coupled drift adjustment when available
        cond_pairs = [(b, c) for b, c in valid_pairs[-5:] if c is not None]
        if current_cond is not None and cond_pairs:
            last_brix, last_cond = cond_pairs[-1]
            cond_delta = current_cond - last_cond
            # As sugar concentrates, conductivity drops while Brix rises (~ -1.8 Bx per +1 mS/cm)
            adjusted = last_brix - 1.8 * cond_delta
            blended = 0.65 * base_est + 0.35 * adjusted
        else:
            blended = base_est

        clamped = round(max(self._brix_min, min(self._brix_max, blended)), 4)
        return clamped, len(recent_brix)

    def _lookup_cached_baseline(
        self, pan_type: str, brix_band: str, config_hash: str
    ) -> tuple[PanBaselineEntry | None, bool]:
        with self._lock:
            if config_hash != self._config_hash:
                self._baseline_cache.clear()
                self._config_hash = config_hash
            key = (config_hash, pan_type, brix_band)
            cached = self._baseline_cache.get(key)
            if cached is not None:
                return cached, True

            pan_table = self._baselines.get(pan_type) or {}
            spec = pan_table.get(brix_band) or pan_table.get("mid")
            if spec is None:
                return None, False

            entry = PanBaselineEntry(
                pan_type=pan_type,
                brix_band=brix_band,
                baseline_brix=float(spec["brix"]),
                baseline_purity=float(spec.get("purity", 82.0)),
                baseline_temp_c=float(spec.get("temp_c", 66.5)),
                sample_count=int(spec.get("samples", 0)),
                config_hash=config_hash,
            )
            self._baseline_cache[key] = entry
            return entry, False

    def resolve_brix(
        self,
        pan_id: str,
        pan_type: str,
        brix_band: str,
        latest_reading: SensorReading | dict[str, Any] | None,
        recent_window: list[dict[str, Any]] | None = None,
        config_hash: str | None = None,
    ) -> FallbackResolution:
        eff_hash = config_hash or self.snapshot().config_hash

        # Tier 1: Live inline refractometer reading
        live_brix, diag_codes = self._diagnose_live_reading(latest_reading)
        if live_brix is not None:
            return FallbackResolution(
                pan_id=pan_id,
                pan_type=pan_type,
                brix_band=brix_band,
                resolved_brix_bx=round(live_brix, 4),
                fallback_tier=TIER_1_LIVE,
                confidence=1.0,
                config_hash=eff_hash,
                cache_hit=False,
                degradation_codes=[REFRACT_LIVE_OK],
                window_samples_used=1,
                detail="Inline refractometer healthy",
            )

        # Tier 2: Recent pan rolling window recovery
        current_cond = self._extract_conductivity(latest_reading) if isinstance(latest_reading, dict) else (
            latest_reading.conductivity_ms_cm if isinstance(latest_reading, SensorReading) else None
        )
        window_brix, win_count = self._resolve_from_recent_window(recent_window or [], current_cond)
        if window_brix is not None:
            conf = round(max(0.55, min(0.88, 0.60 + 0.05 * win_count)), 4)
            return FallbackResolution(
                pan_id=pan_id,
                pan_type=pan_type,
                brix_band=brix_band,
                resolved_brix_bx=window_brix,
                fallback_tier=TIER_2_RECENT_WINDOW,
                confidence=conf,
                config_hash=eff_hash,
                cache_hit=False,
                degradation_codes=diag_codes + [REFRACT_TIER2_WINDOW_RECOVERY],
                window_samples_used=win_count,
                detail=f"Recovered Brix from {win_count} recent valid readings for pan {pan_id}",
            )

        # Tier 3: Pan-type historical baseline (cached per config_hash)
        baseline_entry, cache_hit = self._lookup_cached_baseline(pan_type, brix_band, eff_hash)
        if baseline_entry is not None:
            return FallbackResolution(
                pan_id=pan_id,
                pan_type=pan_type,
                brix_band=brix_band,
                resolved_brix_bx=round(baseline_entry.baseline_brix, 4),
                fallback_tier=TIER_3_PAN_BASELINE,
                confidence=0.45,
                config_hash=eff_hash,
                cache_hit=cache_hit,
                degradation_codes=diag_codes + [REFRACT_TIER3_BASELINE_FALLBACK],
                window_samples_used=0,
                detail=f"Fell back to {pan_type}/{brix_band} historical baseline (samples={baseline_entry.sample_count})",
            )

        # Tier 4: Global emergency safe floor
        return FallbackResolution(
            pan_id=pan_id,
            pan_type=pan_type,
            brix_band=brix_band,
            resolved_brix_bx=EMERGENCY_SAFE_BRIX_FLOOR,
            fallback_tier=TIER_4_GLOBAL_SAFE_FLOOR,
            confidence=0.20,
            config_hash=eff_hash,
            cache_hit=False,
            degradation_codes=diag_codes + [REFRACT_TIER4_EMERGENCY_FLOOR],
            window_samples_used=0,
            detail="No recent readings or pan-type baseline; using emergency safe Brix floor",
        )
