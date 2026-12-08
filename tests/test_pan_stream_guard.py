import unittest

from sugar_pan_feats.pan_stream_guard.contracts import (
    PIT_CLEAN,
    PIT_EMBEDDED_LAB_STRIPPED,
    PIT_EMPTY_TELEMETRY,
    PIT_FUTURE_LAB_REJECTED,
    PIT_FUTURE_TELEMETRY_DROPPED,
    parse_iso_utc,
)
from sugar_pan_feats.pan_stream_guard.service import PanStreamGuardService


class TestPanStreamGuard(unittest.TestCase):
    def setUp(self) -> None:
        self.guard = PanStreamGuardService(default_window_seconds=900)

    def test_future_lab_modification_keeps_historical_frame_unchanged(self) -> None:
        spec = {
            "frame_id": "FRM-A1-PIT",
            "pan_id": "PAN-A1",
            "pan_type": "A_MASSECUITE",
            "frame_cutoff_ts": "2026-12-07T08:15:00Z",
            "telemetry": [
                {"event_ts": "2026-12-07T08:10:00Z", "brix_pct": 79.2, "temp_c": 66.1},
                {"event_ts": "2026-12-07T08:14:00Z", "brix_pct": 79.5, "temp_c": 66.3},
            ],
            "lab_assays": [
                {
                    "assay_id": "LAB-HIST",
                    "sample_ts": "2026-12-07T07:30:00Z",
                    "available_ts": "2026-12-07T08:00:00Z",
                    "apparent_purity_pct": 85.7,
                    "false_grain_lab_score": 0.03,
                    "centrifuge_yield_pct": 55.1,
                }
            ],
        }
        future_a = [
            {
                "assay_id": "LAB-FUTURE-1",
                "sample_ts": "2026-12-07T08:12:00Z",
                "available_ts": "2026-12-07T10:30:00Z",
                "apparent_purity_pct": 62.0,
                "false_grain_lab_score": 0.99,
                "centrifuge_yield_pct": 21.0,
            }
        ]
        res = self.guard.verify_future_label_isolation(spec, future_a)
        self.assertTrue(res["isolated"])
        self.assertEqual(res["base_assay_count"], 1)
        self.assertEqual(res["mutated_rejected_count"], 1)

    def test_delayed_available_ts_blocks_pre_cutoff_sample(self) -> None:
        frame = self.guard.assemble_frame(
            frame_id="FRM-DELAY",
            pan_id="PAN-B1",
            pan_type="B_MASSECUITE",
            frame_cutoff_ts="2026-12-07T09:00:00Z",
            telemetry_events=[{"event_ts": "2026-12-07T08:55:00Z", "brix_pct": 81.1}],
            lab_assays=[
                {
                    "assay_id": "LAB-DELAYED",
                    "sample_ts": "2026-12-07T08:50:00Z",
                    "available_ts": "2026-12-07T09:45:00Z",
                    "apparent_purity_pct": 70.0,
                    "false_grain_lab_score": 0.85,
                }
            ],
        )
        self.assertEqual(len(frame.historical_assays), 0)
        self.assertIsNone(frame.historical_false_grain_avg)
        self.assertIn(PIT_FUTURE_LAB_REJECTED, frame.summary.status_codes)

    def test_embedded_future_lab_fields_stripped_from_telemetry(self) -> None:
        frame = self.guard.assemble_frame(
            frame_id="FRM-STRIP",
            pan_id="PAN-B2",
            pan_type="B_MASSECUITE",
            frame_cutoff_ts="2026-12-07T09:30:00Z",
            telemetry_events=[
                {
                    "event_ts": "2026-12-07T09:25:00Z",
                    "brix_pct": 81.5,
                    "false_grain_lab_score": 0.91,
                    "centrifuge_yield_pct": 40.0,
                }
            ],
        )
        self.assertNotIn("false_grain_lab_score", frame.latest_telemetry)
        self.assertNotIn("centrifuge_yield_pct", frame.latest_telemetry)
        self.assertIn(PIT_EMBEDDED_LAB_STRIPPED, frame.summary.status_codes)
        self.assertEqual(frame.summary.stripped_embedded_lab_count, 2)

    def test_future_and_out_of_window_telemetry_dropped_and_sorted(self) -> None:
        frame = self.guard.assemble_frame(
            frame_id="FRM-SORT",
            pan_id="PAN-A2",
            pan_type="A_MASSECUITE",
            frame_cutoff_ts="2026-12-07T10:00:00Z",
            telemetry_events=[
                {"event_ts": "2026-12-07T09:58:00Z", "brix_pct": 79.9},
                {"event_ts": "2026-12-07T09:30:00Z", "brix_pct": 75.0},
                {"event_ts": "2026-12-07T09:50:00Z", "brix_pct": 78.8},
                {"event_ts": "2026-12-07T10:01:00Z", "brix_pct": 85.0},
            ],
        )
        self.assertEqual(len(frame.valid_telemetry), 2)
        self.assertEqual(frame.latest_telemetry["brix_pct"], 79.9)
        self.assertIn(PIT_FUTURE_TELEMETRY_DROPPED, frame.summary.status_codes)

    def test_timezone_offset_equivalence(self) -> None:
        utc_epoch = parse_iso_utc("2026-12-07T08:00:00Z")
        cst_epoch = parse_iso_utc("2026-12-07T16:00:00+08:00")
        self.assertAlmostEqual(utc_epoch, cst_epoch, places=6)

    def test_empty_telemetry_and_clean_status_codes(self) -> None:
        empty_frame = self.guard.assemble_frame(
            frame_id="FRM-EMPTY",
            pan_id="PAN-C1",
            pan_type="C_MASSECUITE",
            frame_cutoff_ts="2026-12-07T08:00:00Z",
            telemetry_events=[],
        )
        self.assertIn(PIT_EMPTY_TELEMETRY, empty_frame.summary.status_codes)
        clean_frame = self.guard.assemble_frame(
            frame_id="FRM-CLEAN",
            pan_id="PAN-C1",
            pan_type="C_MASSECUITE",
            frame_cutoff_ts="2026-12-07T08:00:00Z",
            telemetry_events=[{"event_ts": "2026-12-07T07:59:00Z", "brix_pct": 84.0}],
        )
        self.assertEqual(clean_frame.summary.status_codes, (PIT_CLEAN,))
        with self.assertRaises(ValueError):
            self.guard.assemble_frame("X", "P", "INVALID_PAN", "2026-12-07T08:00:00Z", [])


if __name__ == "__main__":
    unittest.main()
