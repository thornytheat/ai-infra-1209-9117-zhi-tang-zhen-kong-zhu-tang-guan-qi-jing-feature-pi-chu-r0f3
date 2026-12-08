import math
import unittest

from sugar_pan_feats.seedpan_batch_packer.contracts import (
    EMPTY_SEQUENCE,
    OOD_ACCEPTED,
    OOD_REJECTED,
    HelmholtzCalibrationConfig,
    PanSequenceSample,
)
from sugar_pan_feats.seedpan_batch_packer.service import SeedpanBatchPackerService
from sugar_pan_feats.supersat_welford_stat.service import SupersatWelfordStatService


class TestSeedpanBatchPacker(unittest.TestCase):
    def setUp(self) -> None:
        policy_stats = {
            "massecuite_brix_bx": {"mean": 79.8, "std": 2.4, "count": 2400},
            "apparent_purity_pct": {"mean": 82.0, "std": 9.5, "count": 2400},
            "vacuum_kpa": {"mean": 84.5, "std": 3.2, "count": 2400},
            "massecuite_temp_c": {"mean": 67.2, "std": 2.1, "count": 2400},
            "conductivity_ms_cm": {"mean": 2.35, "std": 0.65, "count": 2400},
            "supersat_ratio": {"mean": 1.18, "std": 0.09, "count": 2400},
            "agitator_load_ratio": {"mean": 0.62, "std": 0.14, "count": 2400},
        }
        locked = SupersatWelfordStatService.build_stats_from_policy(policy_stats)
        self.packer = SeedpanBatchPackerService(
            locked_stats=locked,
            calibration=HelmholtzCalibrationConfig(
                temperature=1.35,
                ood_energy_threshold=-0.45,
                ood_distance_threshold=6.5,
            ),
        )

    def _make_normal_step(self, supersat: float = 1.21) -> dict[str, float]:
        return {
            "massecuite_brix_bx": 80.1,
            "apparent_purity_pct": 85.8,
            "vacuum_kpa": 84.6,
            "massecuite_temp_c": 66.8,
            "conductivity_ms_cm": 2.15,
            "supersat_ratio": supersat,
            "agitator_load_ratio": 0.66,
        }

    def test_batch_invariance_single_vs_mixed_padded_batch(self) -> None:
        short_sample = PanSequenceSample("S-SHORT", "PAN-A1", (self._make_normal_step(1.21),))
        long_sample = PanSequenceSample(
            "S-LONG",
            "PAN-B2",
            tuple(self._make_normal_step(1.10 + 0.02 * i) for i in range(8)),
        )
        mid_sample = PanSequenceSample(
            "S-MID",
            "PAN-R1",
            (self._make_normal_step(1.15), self._make_normal_step(1.19), self._make_normal_step(1.22)),
        )

        single_rep = self.packer.score_samples([short_sample])
        batch_rep = self.packer.score_samples([short_sample, long_sample, mid_sample], pad_to=12)

        p_single = single_rep.predictions[0]
        p_batch = batch_rep.predictions[0]
        self.assertEqual(p_single.recommended_action, p_batch.recommended_action)
        for cls_name in p_single.calibrated_probs:
            diff = abs(p_single.calibrated_probs[cls_name] - p_batch.calibrated_probs[cls_name])
            self.assertLess(diff, 1e-6)
        self.assertLess(abs(p_single.helmholtz_energy - p_batch.helmholtz_energy), 1e-6)

    def test_helmholtz_ood_rejection_on_extreme_pan_collapse(self) -> None:
        in_dist = PanSequenceSample("S-IN", "PAN-A1", (self._make_normal_step(1.21),))
        ood_sample = PanSequenceSample(
            "S-OOD",
            "PAN-C1",
            (
                {
                    "massecuite_brix_bx": 128.5,
                    "apparent_purity_pct": 20.0,
                    "vacuum_kpa": 24.0,
                    "massecuite_temp_c": 94.5,
                    "conductivity_ms_cm": 16.8,
                    "supersat_ratio": 2.4,
                    "agitator_load_ratio": 1.45,
                },
            ),
        )
        rep = self.packer.score_samples([in_dist, ood_sample])
        self.assertFalse(rep.predictions[0].is_ood)
        self.assertEqual(rep.predictions[0].status_code, OOD_ACCEPTED)
        self.assertTrue(rep.predictions[1].is_ood)
        self.assertEqual(rep.predictions[1].status_code, OOD_REJECTED)
        self.assertEqual(rep.ood_rejected_count, 1)

    def test_temperature_calibration_reduces_ece_on_overconfident_logits(self) -> None:
        raw_logits = [
            (0.1, 3.2, 0.2),
            (0.2, 2.9, 0.3),
            (2.8, 0.4, 0.1),
            (0.3, 2.7, 0.2),
            (0.2, 0.4, 2.6),
        ]
        labels = ["SEED_SLURRY_NOW", "HOLD_CONCENTRATE", "HOLD_CONCENTRATE", "SEED_SLURRY_NOW", "HOLD_CONCENTRATE"]
        classes = ("HOLD_CONCENTRATE", "SEED_SLURRY_NOW", "DILUTE_OVERSAT")
        uncal_probs = [
            {classes[i]: p for i, p in enumerate(SeedpanBatchPackerService.stable_softmax(z, temperature=1.0))}
            for z in raw_logits
        ]
        cal_probs = [
            {classes[i]: p for i, p in enumerate(SeedpanBatchPackerService.stable_softmax(z, temperature=2.5))}
            for z in raw_logits
        ]
        ece_uncal = SeedpanBatchPackerService.compute_ece(uncal_probs, labels, n_bins=5)
        ece_cal = SeedpanBatchPackerService.compute_ece(cal_probs, labels, n_bins=5)
        self.assertLess(ece_cal, ece_uncal)

    def test_empty_sequence_handled_without_nan(self) -> None:
        empty = PanSequenceSample("S-EMPTY", "PAN-A1", ())
        rep = self.packer.score_samples([empty])
        self.assertEqual(rep.empty_sequence_count, 1)
        pred = rep.predictions[0]
        self.assertEqual(pred.status_code, EMPTY_SEQUENCE)
        self.assertTrue(all(math.isfinite(v) for v in pred.calibrated_probs.values()))

    def test_extreme_logits_softmax_stability(self) -> None:
        probs = SeedpanBatchPackerService.stable_softmax((500.0, -500.0, 499.0), temperature=1.0)
        self.assertTrue(all(math.isfinite(p) for p in probs))
        self.assertAlmostEqual(sum(probs), 1.0, places=9)

    def test_invalid_temperature_rejected(self) -> None:
        with self.assertRaises(ValueError):
            SeedpanBatchPackerService(calibration=HelmholtzCalibrationConfig(temperature=0.0))


if __name__ == "__main__":
    unittest.main()
