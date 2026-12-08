import unittest

from sugar_pan_feats.brix_schema_bridge.contracts import FeatureLineageNode, SchemaCycleError
from sugar_pan_feats.brix_schema_bridge.service import BrixSchemaBridgeService


class TestBrixSchemaBridge(unittest.TestCase):
    def setUp(self) -> None:
        self.bridge = BrixSchemaBridgeService(initial_config_hash="hash-v1")

    def test_cycle_detection_returns_exact_cycle_path(self) -> None:
        cyclic_nodes = [
            FeatureLineageNode("massecuite_brix_bx", ("crystal_nucleation_index",)),
            FeatureLineageNode("supersat_ratio", ("massecuite_brix_bx",)),
            FeatureLineageNode("crystal_nucleation_index", ("supersat_ratio",)),
        ]
        res = self.bridge.detect_lineage_cycles(cyclic_nodes, raise_on_cycle=False)
        self.assertFalse(res.acyclic)
        self.assertGreaterEqual(len(res.cycle_path), 3)
        self.assertEqual(res.cycle_path[0], res.cycle_path[-1])
        with self.assertRaises(SchemaCycleError) as ctx:
            self.bridge.detect_lineage_cycles(cyclic_nodes, raise_on_cycle=True)
        self.assertIn("->", str(ctx.exception))

    def test_self_reference_cycle_rejected(self) -> None:
        self_ref = [FeatureLineageNode("supersat_ratio", ("supersat_ratio",))]
        with self.assertRaises(SchemaCycleError) as ctx:
            self.bridge.detect_lineage_cycles(self_ref, raise_on_cycle=True)
        self.assertEqual(ctx.exception.cycle_path, ["supersat_ratio", "supersat_ratio"])

    def test_v1_legacy_plc_bridged_to_v3(self) -> None:
        v1_raw = {
            "refract_index": 1.4728,
            "sucrose_pol": 68.1,
            "pan_vac_mmhg": 634.0,
            "temp_f": 151.7,
            "cond_us_cm": 2280.0,
            "motor_amps": 44.8,
            "rated_amps": 70.0,
            "seed_grams": 540.0,
        }
        res = self.bridge.bridge_to_v3(v1_raw, source_generation="v1")
        self.assertEqual(res.target_generation, "v3")
        self.assertAlmostEqual(res.features["massecuite_brix_bx"], 80.1391, places=2)
        self.assertAlmostEqual(res.features["vacuum_kpa"], 84.526, places=2)
        self.assertAlmostEqual(res.features["massecuite_temp_c"], 66.5, places=2)
        self.assertAlmostEqual(res.features["conductivity_ms_cm"], 2.28, places=3)
        self.assertGreater(res.features["supersat_ratio"], 0.9)

    def test_v2_and_v3_bridging_with_override(self) -> None:
        v2_raw = {
            "brix_pct": 0.0,
            "purity_pct": 74.0,
            "vac_kpa": 83.5,
            "temp_c": 68.0,
            "cond_ms": 2.4,
            "torque_pct": 0.64,
            "seed_dose_ml": 600.0,
        }
        res = self.bridge.bridge_to_v3(
            v2_raw,
            source_generation="v2",
            resolved_brix_override=81.4,
        )
        self.assertEqual(res.features["massecuite_brix_bx"], 81.4)
        self.assertIn("supersat_ratio", res.features)
        self.assertIn("crystal_nucleation_index", res.features)

    def test_cache_hit_and_config_hash_invalidation(self) -> None:
        raw = {"brix_pct": 78.2, "purity_pct": 97.5, "vac_kpa": 85.0, "temp_c": 64.5, "cond_ms": 1.4}
        first = self.bridge.bridge_to_v3(raw, source_generation="v2", config_hash="hash-v1")
        second = self.bridge.bridge_to_v3(raw, source_generation="v2", config_hash="hash-v1")
        self.assertFalse(first.cache_hit)
        self.assertTrue(second.cache_hit)

        evicted = self.bridge.on_config_invalidated("hash-v1", "hash-v2")
        self.assertEqual(evicted, 1)
        third = self.bridge.bridge_to_v3(raw, source_generation="v2", config_hash="hash-v2")
        self.assertFalse(third.cache_hit)
        self.assertEqual(third.config_hash, "hash-v2")

    def test_unsupported_generation_raises(self) -> None:
        with self.assertRaises(ValueError):
            self.bridge.bridge_to_v3({"brix_pct": 78.0}, source_generation="v99")


if __name__ == "__main__":
    unittest.main()
