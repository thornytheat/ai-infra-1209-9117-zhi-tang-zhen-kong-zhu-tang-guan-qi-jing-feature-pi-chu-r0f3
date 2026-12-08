from __future__ import annotations

import math
from decimal import Decimal, getcontext
from typing import Any

from .contracts import (
    DEFAULT_EPS,
    MONITORED_CHANNELS,
    STAT_CONSTANT_ZERO_VAR,
    STAT_MISSING_CHANNEL,
    STAT_OK,
    FeatureNormStats,
    PanStatBatchSummary,
    StandardizedPanVector,
    WelfordAccumulatorState,
)


class SupersatWelfordStatService:
    """Single-pass Chan-Welford variance & standardization immune to large offsets and zero variance."""

    def __init__(self, eps: float = DEFAULT_EPS, ddof: int = 0) -> None:
        if eps <= 0.0:
            raise ValueError("eps must be strictly positive")
        if ddof not in (0, 1):
            raise ValueError("ddof must be 0 (population) or 1 (sample)")
        self.eps = float(eps)
        self.ddof = ddof

    @staticmethod
    def update_state(state: WelfordAccumulatorState, value: float) -> WelfordAccumulatorState:
        x = float(value)
        if not math.isfinite(x):
            raise ValueError(f"Non-finite sensor value encountered in channel '{state.channel}': {value}")
        n = state.count + 1
        delta = x - state.mean
        new_mean = state.mean + delta / n
        delta2 = x - new_mean
        new_m2 = state.m2 + delta * delta2
        state.count = n
        state.mean = new_mean
        state.m2 = max(0.0, new_m2)
        state.min_val = x if state.min_val is None else min(state.min_val, x)
        state.max_val = x if state.max_val is None else max(state.max_val, x)
        return state

    @staticmethod
    def merge_states(
        left: WelfordAccumulatorState, right: WelfordAccumulatorState
    ) -> WelfordAccumulatorState:
        if left.channel != right.channel:
            raise ValueError(f"Cannot merge different channels: {left.channel} vs {right.channel}")
        if left.count == 0:
            return WelfordAccumulatorState(
                channel=right.channel,
                count=right.count,
                mean=right.mean,
                m2=right.m2,
                min_val=right.min_val,
                max_val=right.max_val,
            )
        if right.count == 0:
            return WelfordAccumulatorState(
                channel=left.channel,
                count=left.count,
                mean=left.mean,
                m2=left.m2,
                min_val=left.min_val,
                max_val=left.max_val,
            )
        total = left.count + right.count
        delta = right.mean - left.mean
        combined_mean = left.mean + delta * (right.count / total)
        combined_m2 = left.m2 + right.m2 + (delta * delta) * (left.count * right.count / total)
        return WelfordAccumulatorState(
            channel=left.channel,
            count=total,
            mean=combined_mean,
            m2=max(0.0, combined_m2),
            min_val=min(left.min_val, right.min_val) if left.min_val is not None and right.min_val is not None else None,
            max_val=max(left.max_val, right.max_val) if left.max_val is not None and right.max_val is not None else None,
        )

    def finalize_state(self, state: WelfordAccumulatorState, eps: float | None = None) -> FeatureNormStats:
        eff_eps = self.eps if eps is None else float(eps)
        if eff_eps <= 0.0:
            raise ValueError("eps must be strictly positive")
        if state.count == 0:
            return FeatureNormStats(
                channel=state.channel,
                count=0,
                mean=0.0,
                variance=0.0,
                std=math.sqrt(eff_eps),
                eps=eff_eps,
                is_constant=True,
            )
        denom = max(1, state.count - self.ddof)
        raw_var = state.m2 / denom if state.count > self.ddof else 0.0
        variance = max(0.0, raw_var)
        is_constant = variance <= 1e-18
        std = math.sqrt(variance + eff_eps)
        return FeatureNormStats(
            channel=state.channel,
            count=state.count,
            mean=state.mean,
            variance=variance,
            std=std,
            eps=eff_eps,
            is_constant=is_constant,
        )

    def fit_channel_stats(
        self,
        records: list[dict[str, Any]],
        channels: tuple[str, ...] = MONITORED_CHANNELS,
        eps: float | None = None,
    ) -> PanStatBatchSummary:
        accumulators = {ch: WelfordAccumulatorState(channel=ch) for ch in channels}
        for rec in records:
            for ch in channels:
                val = rec.get(ch)
                if val is not None:
                    self.update_state(accumulators[ch], float(val))

        stats_map: dict[str, FeatureNormStats] = {}
        constant_cols: list[str] = []
        for ch in channels:
            st = self.finalize_state(accumulators[ch], eps=eps)
            stats_map[ch] = st
            if st.is_constant:
                constant_cols.append(ch)
        return PanStatBatchSummary(
            sample_count=len(records),
            stats_by_channel=stats_map,
            constant_channels=tuple(constant_cols),
        )

    @staticmethod
    def build_stats_from_policy(
        policy_stats: dict[str, dict[str, Any]],
        eps: float = DEFAULT_EPS,
    ) -> dict[str, FeatureNormStats]:
        built: dict[str, FeatureNormStats] = {}
        for ch, item in policy_stats.items():
            raw_std = max(0.0, float(item.get("std", 1.0)))
            var = raw_std * raw_std
            std = math.sqrt(var + eps)
            built[ch] = FeatureNormStats(
                channel=ch,
                count=int(item.get("count", 1)),
                mean=float(item.get("mean", 0.0)),
                variance=var,
                std=std,
                eps=eps,
                is_constant=(var <= 1e-18),
            )
        return built

    def standardize_record(
        self,
        record: dict[str, Any],
        stats_map: dict[str, FeatureNormStats],
        channels: tuple[str, ...] | None = None,
    ) -> StandardizedPanVector:
        target_channels = channels or tuple(stats_map.keys())
        z_scores: dict[str, float] = {}
        statuses: dict[str, str] = {}
        raw_vals: dict[str, float] = {}
        sq_sum = 0.0

        for ch in target_channels:
            stat = stats_map.get(ch)
            val = record.get(ch)
            if val is None or stat is None:
                z_scores[ch] = 0.0
                statuses[ch] = STAT_MISSING_CHANNEL
                continue
            x = float(val)
            if not math.isfinite(x):
                raise ValueError(f"Non-finite input in channel '{ch}': {val}")
            raw_vals[ch] = x
            if stat.is_constant:
                z = 0.0
                statuses[ch] = STAT_CONSTANT_ZERO_VAR
            else:
                z = (x - stat.mean) / stat.std
                statuses[ch] = STAT_OK
            z_scores[ch] = z
            sq_sum += z * z

        return StandardizedPanVector(
            z_scores=z_scores,
            channel_status=statuses,
            l2_norm=math.sqrt(sq_sum),
            raw_values=raw_vals,
        )

    def compare_with_decimal_oracle(
        self, values: list[float], channel: str = "oracle_probe"
    ) -> dict[str, float]:
        """Compute exact Decimal mean/variance and report Welford numerical deviation."""
        if not values:
            raise ValueError("values cannot be empty for oracle comparison")
        getcontext().prec = 50
        acc = WelfordAccumulatorState(channel=channel)
        for v in values:
            self.update_state(acc, v)
        welford_stats = self.finalize_state(acc)

        dec_vals = [Decimal(str(v)) for v in values]
        n = Decimal(len(dec_vals))
        dec_mean = sum(dec_vals) / n
        denom = n if self.ddof == 0 else max(Decimal(1), n - Decimal(1))
        dec_var = sum((x - dec_mean) ** 2 for x in dec_vals) / denom

        return {
            "welford_mean": welford_stats.mean,
            "oracle_mean": float(dec_mean),
            "mean_abs_err": abs(welford_stats.mean - float(dec_mean)),
            "welford_variance": welford_stats.variance,
            "oracle_variance": float(dec_var),
            "variance_abs_err": abs(welford_stats.variance - float(dec_var)),
            "welford_std": welford_stats.std,
        }
