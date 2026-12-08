import math
import unittest

from sugar_pan_feats.crystal_drift_probe.contracts import (
    BUCKET_BOTH_EMPTY,
    BUCKET_EMPTY_CUR,
    BUCKET_EMPTY_REF,
    DRIFT_OK,
    DRIFT_SEVERE,
    SLICE_EMPTY,
    SLICE_NO_NEGATIVES,
    SLICE_NO_POSITIVES,
    SLICE_VALID,
)
from sugar_pan_feats.crystal_drift_probe.service import CrystalDriftProbeService


class TestCrystalDriftProbe(unittest.TestCase):
    def setUp(self) -> None:
        self.probe = CrystalDriftProbeService(psi_moderate_threshold=0.10, psi_severe_threshold=0.25)

    def test_empty_bucket_and_zero_positive_slice_isolation(self) -> None:
        bins = [70.0, 75.0, 80.0, 85.0, 90.0]
        # Bucket [75, 80) has ref only; [80, 85) has both empty; [85, 90] has cur only
        ref = [72.0, 72.5, 76.0, 77.0]
        cur = [72.0, 73.0, 87.0, 88.0]
        rep = self.probe.compute_channel_drift("massecuite_brix_bx", ref, cur, bins)
        self.assertTrue(math.isfinite(rep.psi))
        self.assertEqual(rep.buckets[1].bucket_status, BUCKET_EMPTY_CUR)
        self.assertEqual(rep.buckets[2].bucket_status, BUCKET_BOTH_EMPTY)
        self.assertEqual(rep.buckets[2].psi_contribution, 0.0)
        self.assertEqual(rep.buckets[3].bucket_status, BUCKET_EMPTY_REF)
        self.assertEqual(rep.empty_bucket_indices, (1, 2, 3))

        slices = self.probe.evaluate_slices(
            y_true=[0, 0, 0, 1, 0, 0],
            y_prob=[0.1, 0.2, 0.15, 0.85, 0.3, 0.1],
            slice_keys=["A_PAN", "A_PAN", "A_PAN", "B_PAN", "B_PAN", "B_PAN"],
        )
        self.assertEqual(slices["A_PAN"].status_code, SLICE_NO_POSITIVES)
        self.assertEqual(slices["A_PAN"].accuracy, 1.0)
        self.assertIsNone(slices["A_PAN"].pr_auc)
        self.assertIsNone(slices["A_PAN"].f1)
        self.assertEqual(slices["B_PAN"].status_code, SLICE_VALID)
        self.assertIsNotNone(slices["B_PAN"].pr_auc)

    def test_identical_distribution_has_zero_psi_and_ks(self) -> None:
        bins = [1.0, 1.1, 1.2, 1.3, 1.4]
        vals = [1.05, 1.15, 1.25, 1.35] * 5
        rep = self.probe.compute_channel_drift("supersat_ratio", vals, vals, bins)
        self.assertEqual(rep.psi, 0.0)
        self.assertEqual(rep.ks_stat, 0.0)
        self.assertEqual(rep.drift_status, DRIFT_OK)

    def test_severe_distribution_shift_flagged(self) -> None:
        bins = [1.0, 1.15, 1.30, 1.50]
        ref = [1.05, 1.08, 1.12, 1.14, 1.10, 1.06]
        cur = [1.35, 1.40, 1.44, 1.48, 1.38, 1.42]
        rep = self.probe.compute_channel_drift("supersat_ratio", ref, cur, bins)
        self.assertEqual(rep.drift_status, DRIFT_SEVERE)
        self.assertEqual(rep.ks_stat, 1.0)

    def test_missing_rates_and_empty_channel_handled(self) -> None:
        bins = [0.0, 2.0, 4.0]
        rep_missing = self.probe.compute_channel_drift(
            "conductivity_ms_cm",
            [1.0, None, 3.0, None],
            [1.5, 2.5, None, 3.5],
            bins,
        )
        self.assertEqual(rep_missing.ref_missing_rate, 0.5)
        self.assertEqual(rep_missing.cur_missing_rate, 0.25)

        rep_empty = self.probe.compute_channel_drift("conductivity_ms_cm", [None, None], [1.0, 2.0], bins)
        self.assertEqual(rep_empty.drift_status, SLICE_EMPTY)
        self.assertEqual(rep_empty.psi, 0.0)

    def test_all_positive_and_empty_slices_handled(self) -> None:
        empty_eval = self.probe.evaluate_single_slice("EMPTY", [], [])
        self.assertEqual(empty_eval.status_code, SLICE_EMPTY)
        self.assertIsNone(empty_eval.accuracy)

        all_pos = self.probe.evaluate_single_slice("ALL_POS", [1, 1, 1], [0.8, 0.9, 0.7])
        self.assertEqual(all_pos.status_code, SLICE_NO_NEGATIVES)
        self.assertEqual(all_pos.recall, 1.0)

    def test_invalid_bin_edges_rejected(self) -> None:
        with self.assertRaises(ValueError):
            self.probe.compute_channel_drift("brix", [78.0], [79.0], [80.0, 75.0])


if __name__ == "__main__":
    unittest.main()
