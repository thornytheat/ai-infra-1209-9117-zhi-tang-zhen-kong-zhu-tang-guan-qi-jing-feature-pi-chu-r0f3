import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from sugar_pan_feats.cli import main as cli_main
from sugar_pan_feats.microbatch_framer.bench import run_benchmark
from sugar_pan_feats.microbatch_framer.contracts import (
    MB_ROUTING_MIXED,
    MB_ROUTING_PAN_ISOLATED,
    MicroBatchConflictError,
)
from sugar_pan_feats.microbatch_framer.fuzz import build_partition_scenario, run_fault_replay, run_fuzz
from sugar_pan_feats.microbatch_framer.service import (
    MicroBatchFramerService,
    PlaceholderSanitizer,
)
from sugar_pan_feats.pipeline import SugarPanEngine
from sugar_pan_feats.server import SugarPanHTTPServer
from sugar_pan_feats.seedpan_batch_packer.contracts import HelmholtzCalibrationConfig, PanSequenceSample
from sugar_pan_feats.seedpan_batch_packer.service import SeedpanBatchPackerService
from sugar_pan_feats.supersat_welford_stat.service import SupersatWelfordStatService


POLICY_STATS = {
    "massecuite_brix_bx": {"mean": 79.8, "std": 2.4, "count": 2400},
    "apparent_purity_pct": {"mean": 82.0, "std": 9.5, "count": 2400},
    "vacuum_kpa": {"mean": 84.5, "std": 3.2, "count": 2400},
    "massecuite_temp_c": {"mean": 67.2, "std": 2.1, "count": 2400},
    "conductivity_ms_cm": {"mean": 2.35, "std": 0.65, "count": 2400},
    "supersat_ratio": {"mean": 1.18, "std": 0.09, "count": 2400},
    "agitator_load_ratio": {"mean": 0.62, "std": 0.14, "count": 2400},
}


def _normal_step(supersat: float = 1.21) -> dict:
    return {
        "massecuite_brix_bx": 80.1,
        "apparent_purity_pct": 85.8,
        "vacuum_kpa": 84.6,
        "massecuite_temp_c": 66.8,
        "conductivity_ms_cm": 2.15,
        "supersat_ratio": supersat,
        "agitator_load_ratio": 0.66,
    }


class TestPlaceholderSanitizer(unittest.TestCase):
    def setUp(self) -> None:
        self.sanitizer = PlaceholderSanitizer(
            {"C_MASSECUITE": {"mid": {"brix": 84.6, "purity": 59.8, "temp_c": 71.0}}}
        )

    def test_placeholders_and_sentinels_are_stripped_with_codes(self) -> None:
        msg = self.sanitizer.sanitize(
            {
                "event_ts": "2026-12-09T07:10:00Z",
                "pan_id": "PAN-X",
                "pan_type": "C_MASSECUITE",
                "schema_generation": "v3",
                "massecuite_brix_bx": None,
                "apparent_purity_pct": "",
                "vacuum_kpa": "--",
                "massecuite_temp_c": -999.0,
                "conductivity_ms_cm": "NA",
                "agitator_load_ratio": "  ",
                "supersat_ratio": float("nan"),
            },
            default_generation="v3",
        )
        for key in (
            "massecuite_brix_bx",
            "apparent_purity_pct",
            "vacuum_kpa",
            "massecuite_temp_c",
            "conductivity_ms_cm",
            "agitator_load_ratio",
            "supersat_ratio",
        ):
            self.assertNotIn(key, msg.clean, f"placeholder field {key} must be removed")
        reasons = {d["reason"] for d in msg.dropped}
        self.assertIn("MB_PLACEHOLDER_NULL_STRIPPED", reasons)
        self.assertIn("MB_PLACEHOLDER_TOKEN_STRIPPED", reasons)
        self.assertIn("MB_PLACEHOLDER_SENTINEL_STRIPPED", reasons)
        self.assertIn("MB_PLACEHOLDER_NONFINITE_STRIPPED", reasons)
        # Missing purity/temp recovered from pan-type baseline with codes.
        self.assertEqual(msg.clean["purity_pct"], 59.8)
        self.assertEqual(msg.clean["temp_c"], 71.0)
        self.assertIn("MB_PURITY_BASELINE_FALLBACK", msg.codes)
        self.assertIn("MB_TEMP_BASELINE_FALLBACK", msg.codes)

    def test_numeric_strings_are_coerced_and_event_key_is_stable(self) -> None:
        raw = {
            "event_ts": "2026-12-09T07:10:00Z",
            "pan_id": "PAN-X",
            "schema_generation": "v2",
            "brix_pct": "80.25",
            "purity_pct": 85.1,
            "temp_c": 66.9,
            "vac_kpa": 84.4,
            "cond_ms": 2.2,
            "torque_pct": 0.6,
        }
        a = self.sanitizer.sanitize(dict(raw), default_generation="v2")
        b = self.sanitizer.sanitize(dict(raw), default_generation="v2")
        self.assertEqual(a.clean["brix_pct"], 80.25)
        self.assertEqual(a.event_key, b.event_key)
        self.assertTrue(a.event_key.startswith("PAN-X::"))
        # Explicit event ids dominate and are stable across retries.
        raw["event_id"] = "MSG-123"
        c = self.sanitizer.sanitize(raw, default_generation="v2")
        self.assertEqual(c.event_key, "PAN-X::MSG-123")

    def test_unknown_generation_rejected(self) -> None:
        with self.assertRaises(ValueError):
            self.sanitizer.sanitize(
                {"event_ts": "2026-12-09T07:10:00Z", "schema_generation": "v9"},
                default_generation="v3",
            )

    def test_missing_timestamp_rejected(self) -> None:
        with self.assertRaises(ValueError):
            self.sanitizer.sanitize({"schema_generation": "v3"}, default_generation="v3")


class TestMicrobatchIdempotency(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.engine = SugarPanEngine(db_path=str(self.tmp / "mb_idem.sqlite"))

    def tearDown(self) -> None:
        self.engine.close()
        self._tmp.cleanup()

    def _payload(self) -> dict:
        return {
            "batches": [
                {
                    "batch_id": "MB-IDEM-1",
                    "messages": [
                        {"event_ts": "2026-12-09T07:10:00Z", "pan_id": "PAN-A1",
                         "pan_type": "A_MASSECUITE", "schema_generation": "v2",
                         "brix_pct": 80.1, "purity_pct": 85.8, "vac_kpa": 84.6,
                         "temp_c": 66.8, "cond_ms": 2.15, "torque_pct": 0.66},
                        {"event_ts": "2026-12-09T07:11:00Z", "pan_id": "PAN-A1",
                         "pan_type": "A_MASSECUITE", "schema_generation": "v3",
                         "massecuite_brix_bx": 80.4, "apparent_purity_pct": 85.7,
                         "vacuum_kpa": 84.7, "massecuite_temp_c": 66.9,
                         "conductivity_ms_cm": 2.1, "supersat_ratio": 1.21,
                         "agitator_load_ratio": 0.66},
                    ],
                },
                {
                    "batch_id": "MB-IDEM-2",
                    "messages": [
                        {"event_ts": "2026-12-09T07:12:00Z", "pan_id": "PAN-C1",
                         "pan_type": "C_MASSECUITE", "schema_generation": "v3",
                         "massecuite_brix_bx": 84.9, "apparent_purity_pct": 59.6,
                         "vacuum_kpa": 84.2, "massecuite_temp_c": 71.0,
                         "conductivity_ms_cm": 2.1, "supersat_ratio": 1.22,
                         "agitator_load_ratio": 0.64},
                    ],
                },
            ]
        }

    def test_replay_same_payload_adds_no_frames_or_chain_entries(self) -> None:
        payload = self._payload()
        r1 = self.engine.process_microbatch_payload(payload, routing="auto")
        self.assertEqual(r1["frame_count"], 2)
        self.assertEqual(r1["frames_fresh"], 2)
        chain_after_first = self.engine.feat_audit.verify_chain(raise_on_tamper=True).total_entries

        r2 = self.engine.process_microbatch_payload(payload, routing="auto")
        self.assertEqual(r2["frames_fresh"], 0)
        self.assertEqual(r2["frames_replayed"], 2)
        self.assertEqual(r2["batch_duplicate_count"], 2)
        chain_after_second = self.engine.feat_audit.verify_chain(raise_on_tamper=True).total_entries
        self.assertEqual(chain_after_second, chain_after_first)

        # Every canonical frame id appears exactly once in the provenance chain.
        entries = self.engine.feat_audit.list_entries()
        mb_frame_ids = [e.frame_id for e in entries if e.frame_id.startswith("FRM-MB-")]
        expected = [f["frame_id"] for f in r1["frames"]]
        self.assertEqual(sorted(mb_frame_ids), sorted(expected))
        self.assertEqual(len(mb_frame_ids), len(set(mb_frame_ids)))
        # Replayed frames are content-identical.
        cmp = MicroBatchFramerService.compare_frame_maps(r1["frames"], r2["frames"], tol=0.0)
        self.assertTrue(cmp["matched"], cmp)
        # Registry holds exactly the two frames.
        reg_count = self.engine.store.query_one("SELECT COUNT(*) AS c FROM pan_frame_registry;")["c"]
        self.assertEqual(reg_count, 2)

    def test_same_batch_id_different_content_conflicts(self) -> None:
        svc = self.engine.microbatch
        svc.ingest_batch(
            {"batch_id": "MB-CF", "messages": [
                {"event_ts": "2026-12-09T07:10:00Z", "pan_id": "PAN-CF",
                 "pan_type": "A_MASSECUITE", "schema_generation": "v3",
                 "massecuite_brix_bx": 80.1}]}
        )
        with self.assertRaises(MicroBatchConflictError):
            svc.ingest_batch(
                {"batch_id": "MB-CF", "messages": [
                    {"event_ts": "2026-12-09T07:11:00Z", "pan_id": "PAN-CF",
                     "pan_type": "A_MASSECUITE", "schema_generation": "v3",
                     "massecuite_brix_bx": 81.1}]}
            )

    def test_duplicate_messages_inside_one_batch_deduplicate_events(self) -> None:
        msg = {
            "event_ts": "2026-12-09T07:10:00Z", "pan_id": "PAN-DD",
            "pan_type": "A_MASSECUITE", "schema_generation": "v3",
            "massecuite_brix_bx": 80.1, "apparent_purity_pct": 85.8,
            "vacuum_kpa": 84.6, "massecuite_temp_c": 66.8,
            "conductivity_ms_cm": 2.15, "supersat_ratio": 1.21,
            "agitator_load_ratio": 0.66,
        }
        outcome = self.engine.microbatch.ingest_batch(
            {"batch_id": "MB-DD", "messages": [json.loads(json.dumps(msg)), json.loads(json.dumps(msg))]}
        )
        self.assertEqual(outcome.new_event_count, 1)
        self.assertEqual(outcome.duplicate_event_count, 1)


class TestPartitionInvariance(unittest.TestCase):
    def test_shuffled_retried_partition_matches_ordered_and_oracle(self) -> None:
        scenario = build_partition_scenario(seed=11, pans=8, events_per_pan=8)
        tmp = Path(tempfile.mkdtemp(prefix="test_partition_"))
        eng_a = SugarPanEngine(db_path=str(tmp / "ordered.sqlite"))
        eng_b = SugarPanEngine(db_path=str(tmp / "shuffled.sqlite"))
        try:
            rep_ordered = eng_a.process_microbatch_payload(
                scenario["ordered_batches"], routing="auto"
            )
            rep_shuffled = eng_b.process_microbatch_payload(
                scenario["shuffled_batches"], routing="auto"
            )
            cross = MicroBatchFramerService.compare_frame_maps(
                rep_ordered["frames"], rep_shuffled["frames"], tol=1e-6
            )
            self.assertTrue(cross["matched"], cross)
            self.assertEqual(cross["max_prob_abs_diff"], 0.0)

            # Direct single-continuous-run oracle through the existing entry.
            streams = eng_a.microbatch.load_streams()
            specs = eng_a.microbatch.plan_frame_specs(streams)
            oracle = eng_a.process_frames(specs, kernel="compact")
            oracle_cmp = MicroBatchFramerService.compare_frame_maps(
                rep_ordered["frames"], oracle["results"], tol=1e-6
            )
            self.assertTrue(oracle_cmp["matched"], oracle_cmp)

            # Same-engine replay on the shuffled side is a no-op for frames.
            audit_before = eng_b.feat_audit.verify_chain().total_entries
            rep_replay = eng_b.process_microbatch_payload(
                scenario["shuffled_batches"], routing="auto"
            )
            audit_after = eng_b.feat_audit.verify_chain().total_entries
            self.assertEqual(rep_replay["frames_fresh"], 0)
            self.assertEqual(rep_replay["frames_replayed"], scenario["pans"])
            self.assertEqual(audit_after, audit_before)
        finally:
            eng_a.close()
            eng_b.close()


class TestSampleMicrobatchFile(unittest.TestCase):
    def test_committed_sample_is_dirty_but_well_formed_and_verifiable(self) -> None:
        tmp = Path(tempfile.mkdtemp(prefix="test_sample_mb_"))
        engine = SugarPanEngine(db_path=str(tmp / "sample.sqlite"))
        try:
            report = engine.run_microbatch_file("microbatch_season.json")
            self.assertEqual(report["batch_count"], 5)
            self.assertEqual(report["frame_count"], 4)
            self.assertGreater(report["placeholder_stripped"], 0)
            self.assertTrue(any(c.startswith("MB_PLACEHOLDER") for c in report["code_counts"]))
            self.assertIn("MB_PURITY_BASELINE_FALLBACK", report["code_counts"])
            self.assertTrue(report["audit_verification"]["valid"])
            frame_ids = [f["frame_id"] for f in report["frames"]]
            self.assertEqual(len(frame_ids), len(set(frame_ids)))
            for frame in report["frames"]:
                pred = frame["prediction"]
                self.assertIn(pred["recommended_action"], {
                    "HOLD_CONCENTRATE", "SEED_SLURRY_NOW", "DILUTE_OVERSAT", "REJECT_OOD_MANUAL_CHECK"
                })
                for prob in pred["calibrated_probs"].values():
                    self.assertTrue(0.0 <= prob <= 1.0)
                sup = frame["bridged_v3"]["features"]["supersat_ratio"]
                self.assertTrue(0.4 <= sup <= 2.5)
            # Re-running the same loaded payload on the same engine replays.
            payload = json.loads(
                (Path(__file__).resolve().parents[1] / "sample_data" / "microbatch_season.json").read_text(
                    encoding="utf-8"
                )
            )
            second = engine.process_microbatch_payload(payload)
            self.assertEqual(second["frames_fresh"], 0)
            self.assertEqual(second["frames_replayed"], 4)
        finally:
            engine.close()


class TestRoutingAdjudication(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.engine = SugarPanEngine(db_path=str(Path(self._tmp.name) / "route.sqlite"))

    def tearDown(self) -> None:
        self.engine.close()
        self._tmp.cleanup()

    def test_auto_chooses_isolated_for_tiny_and_mixed_for_large(self) -> None:
        svc = self.engine.microbatch
        tiny = svc.adjudicate_routing(2, [3, 4], "auto")
        self.assertEqual(tiny.effective, MB_ROUTING_PAN_ISOLATED)
        large = svc.adjudicate_routing(1200, [5] * 1200, "auto", bucket_size=512)
        self.assertEqual(large.effective, MB_ROUTING_MIXED)
        self.assertEqual(large.bucket_count, 3)
        self.assertEqual(
            large.batch_invariance_guarantee,
            "PER_SAMPLE_VALID_MASK_AND_LOCKED_STATS",
        )
        self.assertTrue(any("identical per-frame results" in r for r in large.reasons))
        forced_iso = svc.adjudicate_routing(100, [2], "pan_isolated")
        self.assertEqual(forced_iso.effective, MB_ROUTING_PAN_ISOLATED)
        forced_mix = svc.adjudicate_routing(3, [2], "mixed")
        self.assertEqual(forced_mix.effective, MB_ROUTING_MIXED)
        with self.assertRaises(ValueError):
            svc.adjudicate_routing(3, [2], "bogus")


class TestPackerCompactDenseParity(unittest.TestCase):
    def setUp(self) -> None:
        locked = SupersatWelfordStatService.build_stats_from_policy(POLICY_STATS)
        self.packer = SeedpanBatchPackerService(
            locked_stats=locked,
            calibration=HelmholtzCalibrationConfig(
                temperature=1.35, ood_energy_threshold=-0.45, ood_distance_threshold=6.5
            ),
        )

    def test_compact_kernel_matches_dense_padded_kernel_exactly(self) -> None:
        samples = [
            PanSequenceSample("S-SHORT", "PAN-A", (_normal_step(1.21),)),
            PanSequenceSample(
                "S-LONG", "PAN-B",
                tuple(_normal_step(1.10 + 0.02 * i) for i in range(8)),
            ),
            PanSequenceSample(
                "S-MID", "PAN-R",
                (_normal_step(1.15), _normal_step(1.19), _normal_step(1.22)),
            ),
            PanSequenceSample("S-EMPTY", "PAN-C", ()),
        ]
        compact = self.packer.score_samples(samples, pad_to=12, kernel="compact")
        dense = self.packer.score_samples(samples, pad_to=12, kernel="dense")
        self.assertEqual([p.sample_id for p in compact.predictions],
                         [p.sample_id for p in dense.predictions])
        for pc, pd in zip(compact.predictions, dense.predictions):
            self.assertEqual(pc.status_code, pd.status_code)
            self.assertEqual(pc.recommended_action, pd.recommended_action)
            self.assertEqual(pc.raw_logits, pd.raw_logits)
            self.assertEqual(pc.calibrated_probs, pd.calibrated_probs)
            self.assertEqual(pc.helmholtz_energy, pd.helmholtz_energy)
            self.assertEqual(pc.standardized_distance, pd.standardized_distance)
            self.assertEqual(pc.valid_steps_used, pd.valid_steps_used)


class TestMicrobatchCLI(unittest.TestCase):
    def test_run_cli_twice_is_idempotent_and_fault_fuzz_commands_pass(self) -> None:
        tmp = Path(tempfile.mkdtemp(prefix="test_cli_mb_"))
        db = tmp / "cli_mb.sqlite"
        sample = Path(__file__).resolve().parents[1] / "sample_data" / "microbatch_season.json"
        out1 = tmp / "run1.json"
        out2 = tmp / "run2.json"
        self.assertEqual(
            cli_main(["--db-path", str(db), "run", "--input", str(sample), "--output", str(out1)]),
            0,
        )
        self.assertTrue(out1.is_file())
        r1 = json.loads(out1.read_text(encoding="utf-8"))
        self.assertEqual(r1["frame_count"], 4)
        self.assertEqual(
            cli_main(["--db-path", str(db), "run", "--input", str(sample), "--output", str(out2)]),
            0,
        )
        r2 = json.loads(out2.read_text(encoding="utf-8"))
        self.assertEqual(r2["frames_fresh"], 0)
        self.assertEqual(r2["frames_replayed"], 4)
        self.assertEqual(
            [f["frame_id"] for f in r1["frames"]],
            [f["frame_id"] for f in r2["frames"]],
        )
        self.assertEqual(cli_main(["--db-path", str(db), "fault-replay"]), 0)
        self.assertEqual(cli_main(["--db-path", str(db), "fuzz", "--iterations", "1"]), 0)


class TestMicrobatchHTTPEndpoint(unittest.TestCase):
    def test_ingest_route_and_replay(self) -> None:
        tmp = Path(tempfile.mkdtemp(prefix="test_http_mb_"))
        engine = SugarPanEngine(db_path=str(tmp / "http_mb.sqlite"))
        srv = SugarPanHTTPServer(("127.0.0.1", 0), engine)
        port = srv.server_address[1]
        thread = threading.Thread(target=srv.serve_forever, daemon=True)
        thread.start()

        def post(body: dict) -> tuple[int, dict]:
            data = json.dumps(body).encode("utf-8")
            req = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/microbatches/ingest",
                data=data, headers={"Content-Type": "application/json"}, method="POST",
            )
            try:
                with urllib.request.urlopen(req, timeout=10) as resp:
                    return resp.status, json.loads(resp.read().decode("utf-8"))
            except urllib.error.HTTPError as err:
                return err.code, json.loads(err.read().decode("utf-8"))

        payload = {
            "routing": "auto",
            "batches": [
                {"batch_id": "HTTP-MB-1", "messages": [
                    {"event_ts": "2026-12-09T07:10:00Z", "pan_id": "PAN-HTTP-1",
                     "pan_type": "A_MASSECUITE", "schema_generation": "v2",
                     "brix_pct": 80.1, "purity_pct": 85.8, "vac_kpa": 84.6,
                     "temp_c": 66.8, "cond_ms": 2.15, "torque_pct": 0.66}]},
                {"batch_id": "HTTP-MB-2", "messages": [
                    {"event_ts": "2026-12-09T07:11:00Z", "pan_id": "PAN-HTTP-2",
                     "pan_type": "C_MASSECUITE", "schema_generation": "v3",
                     "massecuite_brix_bx": 84.9, "apparent_purity_pct": 59.6,
                     "vacuum_kpa": 84.2, "massecuite_temp_c": 71.0,
                     "conductivity_ms_cm": 2.1, "supersat_ratio": 1.22,
                     "agitator_load_ratio": 0.64}]},
            ],
        }
        try:
            st, first = post(payload)
            self.assertEqual(st, 200, first)
            self.assertEqual(first["frame_count"], 2)
            self.assertEqual(first["frames_fresh"], 2)
            st, second = post(payload)
            self.assertEqual(st, 200, second)
            self.assertEqual(second["frames_fresh"], 0)
            self.assertEqual(second["frames_replayed"], 2)
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/routes", timeout=5) as resp:
                routes = json.loads(resp.read().decode("utf-8"))["routes"]
            self.assertIn("/api/microbatches/ingest", [r["path"] for r in routes])
        finally:
            srv.shutdown()
            srv.server_close()
            engine.close()
            thread.join(timeout=2)


class TestBenchmarkHarnessSmoke(unittest.TestCase):
    def test_small_benchmark_produces_all_strategies_and_gates(self) -> None:
        report = run_benchmark(pans=80, events_per_pan=4, repeats=1)
        payload = report.to_dict()
        self.assertEqual(set(payload["strategies"]),
                         {"pan_isolated", "mixed_dense", "mixed_compact"})
        for metrics in payload["strategies"].values():
            self.assertGreater(metrics["throughput_frames_per_sec"], 0)
            self.assertGreater(metrics["peak_rss_kb"], 0)
        self.assertIn("throughput_speedup_compact_vs_pan_isolated", payload["gates"])
        self.assertIn("tracemalloc_peak_ratio_compact_vs_dense", payload["gates"])
        # JSON must be serializable for the CLI contract.
        json.dumps(payload, allow_nan=False)


class TestFuzzAndFaultCorpus(unittest.TestCase):
    def test_fault_replay_all_cases_pass(self) -> None:
        report = run_fault_replay()
        self.assertTrue(report.passed, [c.to_dict() for c in report.checks if not c.passed])
        self.assertEqual(len(report.checks), 10)

    def test_fuzz_one_iteration_passes(self) -> None:
        report = run_fuzz(seed=123, iterations=1)
        self.assertTrue(report.passed, [c.to_dict() for c in report.checks if not c.passed])


if __name__ == "__main__":
    unittest.main()
