import math
import unittest

from sugar_pan_feats.supersat_welford_stat.contracts import (
    STAT_CONSTANT_ZERO_VAR,
    STAT_MISSING_CHANNEL,
    STAT_OK,
    WelfordAccumulatorState,
)
from sugar_pan_feats.supersat_welford_stat.service import SupersatWelfordStatService


class TestSupersatWelfordStat(unittest.TestCase):
    def setUp(self) -> None:
        self.stat_svc = SupersatWelfordStatService(eps=1e-8, ddof=0)

    def test_large_offset_and_zero_variance_stability(self) -> None:
        offset_vals = [1e5 + 1e-4 * i for i in range(1, 201)]
        oracle = self.stat_svc.compare_with_decimal_oracle(offset_vals, channel="pressure_offset")
        self.assertLess(oracle["mean_abs_err"], 1e-9)
        self.assertLess(oracle["variance_abs_err"], 1e-9)
        self.assertGreater(oracle["welford_variance"], 0.0)
        self.assertTrue(math.isfinite(oracle["welford_std"]))

        records = [{"massecuite_brix_bx": 80.0, "vacuum_kpa": 84.5} for _ in range(10)]
        summary = self.stat_svc.fit_channel_stats(records, channels=("massecuite_brix_bx", "vacuum_kpa"))
        self.assertEqual(set(summary.constant_channels), {"massecuite_brix_bx", "vacuum_kpa"})
        vec = self.stat_svc.standardize_record(
            {"massecuite_brix_bx": 80.0, "vacuum_kpa": 84.5},
            summary.stats_by_channel,
        )
        self.assertEqual(vec.z_scores["massecuite_brix_bx"], 0.0)
        self.assertEqual(vec.channel_status["massecuite_brix_bx"], STAT_CONSTANT_ZERO_VAR)
        self.assertTrue(math.isfinite(vec.l2_norm))

    def test_parallel_state_merge_matches_single_pass(self) -> None:
        values = [76.2, 78.4, 79.9, 81.3, 83.1, 84.7, 77.5, 80.2]
        full = WelfordAccumulatorState(channel="massecuite_brix_bx")
        for v in values:
            self.stat_svc.update_state(full, v)

        left = WelfordAccumulatorState(channel="massecuite_brix_bx")
        right = WelfordAccumulatorState(channel="massecuite_brix_bx")
        for v in values[:3]:
            self.stat_svc.update_state(left, v)
        for v in values[3:]:
            self.stat_svc.update_state(right, v)
        merged = self.stat_svc.merge_states(left, right)

        full_stat = self.stat_svc.finalize_state(full)
        merged_stat = self.stat_svc.finalize_state(merged)
        self.assertAlmostEqual(full_stat.mean, merged_stat.mean, places=10)
        self.assertAlmostEqual(full_stat.variance, merged_stat.variance, places=10)

    def test_missing_channel_handled_with_explicit_status(self) -> None:
        records = [
            {"massecuite_brix_bx": 78.0, "vacuum_kpa": 83.0},
            {"massecuite_brix_bx": 82.0, "vacuum_kpa": 85.0},
        ]
        summary = self.stat_svc.fit_channel_stats(records, channels=("massecuite_brix_bx", "vacuum_kpa"))
        vec = self.stat_svc.standardize_record(
            {"massecuite_brix_bx": 80.0},
            summary.stats_by_channel,
        )
        self.assertEqual(vec.channel_status["massecuite_brix_bx"], STAT_OK)
        self.assertEqual(vec.channel_status["vacuum_kpa"], STAT_MISSING_CHANNEL)
        self.assertEqual(vec.z_scores["vacuum_kpa"], 0.0)

    def test_empty_accumulator_returns_eps_bounded_std(self) -> None:
        empty = WelfordAccumulatorState(channel="conductivity_ms_cm")
        stat = self.stat_svc.finalize_state(empty)
        self.assertEqual(stat.count, 0)
        self.assertTrue(stat.is_constant)
        self.assertAlmostEqual(stat.std, math.sqrt(1e-8), places=12)

    def test_non_finite_sensor_value_rejected(self) -> None:
        acc = WelfordAccumulatorState(channel="supersat_ratio")
        with self.assertRaises(ValueError):
            self.stat_svc.update_state(acc, float("nan"))
        with self.assertRaises(ValueError):
            self.stat_svc.update_state(acc, float("inf"))

    def test_sample_ddof_one_matches_expected_variance(self) -> None:
        sample_svc = SupersatWelfordStatService(eps=1e-12, ddof=1)
        acc = WelfordAccumulatorState(channel="supersat_ratio")
        for v in [1.10, 1.20, 1.30]:
            sample_svc.update_state(acc, v)
        st = sample_svc.finalize_state(acc)
        self.assertAlmostEqual(st.mean, 1.20, places=10)
        self.assertAlmostEqual(st.variance, 0.01, places=10)


if __name__ == "__main__":
    unittest.main()
