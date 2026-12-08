import unittest

from sugar_pan_feats.refract_outage_mux.contracts import (
    REFRACT_DROPOUT_ZERO,
    REFRACT_LIVE_OK,
    REFRACT_SPIKE_OUT_OF_RANGE,
    REFRACT_STALE_HEARTBEAT,
    REFRACT_TIER2_WINDOW_RECOVERY,
    REFRACT_TIER3_BASELINE_FALLBACK,
    REFRACT_TIER4_EMERGENCY_FLOOR,
    TIER_1_LIVE,
    TIER_2_RECENT_WINDOW,
    TIER_3_PAN_BASELINE,
    TIER_4_GLOBAL_SAFE_FLOOR,
)
from sugar_pan_feats.refract_outage_mux.service import RefractOutageMuxService


class TestRefractOutageMux(unittest.TestCase):
    def setUp(self) -> None:
        self.baselines = {
            "A_MASSECUITE": {"mid": {"brix": 79.4, "purity": 85.8, "temp_c": 66.5, "samples": 680}},
            "B_MASSECUITE": {"mid": {"brix": 81.5, "purity": 72.5, "temp_c": 68.5, "samples": 560}},
            "C_MASSECUITE": {"high": {"brix": 88.4, "purity": 58.2, "temp_c": 72.5, "samples": 360}},
        }
        self.mux = RefractOutageMuxService(self.baselines, initial_config_hash="cfg-v1")

    def test_tier1_live_healthy_refractometer(self) -> None:
        res = self.mux.resolve_brix(
            pan_id="PAN-A1",
            pan_type="A_MASSECUITE",
            brix_band="mid",
            latest_reading={"massecuite_brix_bx": 79.8, "refract_ok": True, "heartbeat_age_sec": 5.0},
        )
        self.assertEqual(res.fallback_tier, TIER_1_LIVE)
        self.assertEqual(res.resolved_brix_bx, 79.8)
        self.assertEqual(res.degradation_codes, [REFRACT_LIVE_OK])
        self.assertEqual(res.confidence, 1.0)

    def test_tier2_recent_window_recovers_zero_dropout(self) -> None:
        recent = [
            {"brix_pct": 81.0, "cond_ms": 2.50, "refract_ok": True},
            {"brix_pct": 81.2, "cond_ms": 2.40, "refract_ok": True},
        ]
        res = self.mux.resolve_brix(
            pan_id="PAN-B2",
            pan_type="B_MASSECUITE",
            brix_band="mid",
            latest_reading={"brix_pct": 0.0, "cond_ms": 2.30, "refract_ok": False},
            recent_window=recent,
        )
        self.assertEqual(res.fallback_tier, TIER_2_RECENT_WINDOW)
        self.assertIn(REFRACT_DROPOUT_ZERO, res.degradation_codes)
        self.assertIn(REFRACT_TIER2_WINDOW_RECOVERY, res.degradation_codes)
        self.assertGreater(res.resolved_brix_bx, 80.5)
        self.assertLess(res.resolved_brix_bx, 82.5)

    def test_tier3_pan_type_baseline_for_spike_and_empty_window(self) -> None:
        res = self.mux.resolve_brix(
            pan_id="PAN-C1",
            pan_type="C_MASSECUITE",
            brix_band="high",
            latest_reading={"massecuite_brix_bx": 135.0, "refract_ok": True},
            recent_window=[],
        )
        self.assertEqual(res.fallback_tier, TIER_3_PAN_BASELINE)
        self.assertEqual(res.resolved_brix_bx, 88.4)
        self.assertIn(REFRACT_SPIKE_OUT_OF_RANGE, res.degradation_codes)
        self.assertIn(REFRACT_TIER3_BASELINE_FALLBACK, res.degradation_codes)

    def test_config_hash_invalidation_clears_stale_baseline_cache(self) -> None:
        first = self.mux.resolve_brix(
            pan_id="PAN-A1",
            pan_type="A_MASSECUITE",
            brix_band="mid",
            latest_reading=None,
            config_hash="cfg-v1",
        )
        second = self.mux.resolve_brix(
            pan_id="PAN-A1",
            pan_type="A_MASSECUITE",
            brix_band="mid",
            latest_reading=None,
            config_hash="cfg-v1",
        )
        self.assertFalse(first.cache_hit)
        self.assertTrue(second.cache_hit)

        updated_baselines = {
            "A_MASSECUITE": {"mid": {"brix": 80.2, "purity": 86.0, "temp_c": 66.8, "samples": 900}},
        }
        evicted = self.mux.on_config_invalidated("cfg-v1", "cfg-v2", updated_baselines=updated_baselines)
        self.assertEqual(evicted, 1)

        third = self.mux.resolve_brix(
            pan_id="PAN-A1",
            pan_type="A_MASSECUITE",
            brix_band="mid",
            latest_reading=None,
            config_hash="cfg-v2",
        )
        self.assertFalse(third.cache_hit)
        self.assertEqual(third.resolved_brix_bx, 80.2)
        self.assertEqual(third.config_hash, "cfg-v2")

    def test_stale_heartbeat_triggers_fallback(self) -> None:
        res = self.mux.resolve_brix(
            pan_id="PAN-B2",
            pan_type="B_MASSECUITE",
            brix_band="mid",
            latest_reading={"brix_pct": 81.5, "refract_ok": True, "heartbeat_age_sec": 360.0},
            recent_window=[],
        )
        self.assertEqual(res.fallback_tier, TIER_3_PAN_BASELINE)
        self.assertIn(REFRACT_STALE_HEARTBEAT, res.degradation_codes)

    def test_tier4_emergency_safe_floor_for_unknown_pan_type(self) -> None:
        res = self.mux.resolve_brix(
            pan_id="PAN-X9",
            pan_type="UNKNOWN_PAN",
            brix_band="mid",
            latest_reading=None,
            recent_window=[],
        )
        self.assertEqual(res.fallback_tier, TIER_4_GLOBAL_SAFE_FLOOR)
        self.assertIn(REFRACT_TIER4_EMERGENCY_FLOOR, res.degradation_codes)
        self.assertEqual(res.resolved_brix_bx, 78.5)


if __name__ == "__main__":
    unittest.main()
