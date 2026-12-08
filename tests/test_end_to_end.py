import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from sugar_pan_feats.cli import main as cli_main
from sugar_pan_feats.pipeline import SugarPanEngine
from sugar_pan_feats.server import SugarPanHTTPServer


class TestEndToEnd(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_clean_and_degraded_samples_end_to_end(self) -> None:
        db_path = self.tmp_dir / "e2e_pan.sqlite"
        engine = SugarPanEngine(db_path=db_path)
        try:
            clean = engine.run_sample_file("massecuite_feature_stream.json")
            self.assertEqual(clean["batch_size"], 2)
            self.assertEqual(clean["ood_rejected_count"], 0)
            self.assertEqual(clean["results"][0]["refract_fallback"]["fallback_tier"], "TIER_1_LIVE_SENSOR")

            degraded = engine.run_sample_file("refract_outage_dirty.json")
            self.assertEqual(degraded["batch_size"], 2)
            self.assertEqual(degraded["ood_rejected_count"], 1)
            r0 = degraded["results"][0]
            self.assertEqual(r0["refract_fallback"]["fallback_tier"], "TIER_2_RECENT_PAN_WINDOW")
            self.assertIn("PIT_FUTURE_LAB_REJECTED", r0["stream_guard"]["status_codes"])
            r1 = degraded["results"][1]
            self.assertEqual(r1["refract_fallback"]["fallback_tier"], "TIER_3_PAN_TYPE_BASELINE")
            self.assertTrue(r1["prediction"]["is_ood"])

            audit_ver = engine.feat_audit.verify_chain(raise_on_tamper=True)
            self.assertTrue(audit_ver.valid)
            self.assertGreaterEqual(audit_ver.total_entries, 4)
        finally:
            engine.close()

    def test_unwritable_sqlite_path_falls_back_to_memory_store(self) -> None:
        blocker_file = self.tmp_dir / "blocker_file"
        blocker_file.write_text("not a directory", encoding="utf-8")
        unwritable_db = blocker_file / "nested.sqlite"

        engine = SugarPanEngine(db_path=unwritable_db)
        try:
            health = engine.health_summary()
            self.assertEqual(health["status"], "ok")
            self.assertTrue(health["storage"]["degraded_memory_mode"])
            self.assertIn("fell back to :memory:", health["storage"]["degradation_reason"])

            res = engine.run_sample_file("massecuite_feature_stream.json")
            self.assertEqual(res["batch_size"], 2)
            self.assertTrue(engine.feat_audit.verify_chain().valid)
        finally:
            engine.close()

    def test_cli_subcommands_demo_degraded_drift_publish_audit(self) -> None:
        db_path = self.tmp_dir / "cli_pan.sqlite"
        snap_path = self.tmp_dir / "cli_audit_snapshot.json"

        self.assertEqual(cli_main(["--db-path", str(db_path), "demo"]), 0)
        self.assertEqual(cli_main(["--db-path", str(db_path), "degraded"]), 0)
        self.assertEqual(cli_main(["--db-path", str(db_path), "drift"]), 0)
        self.assertEqual(
            cli_main(["--db-path", str(db_path), "contract-publish", "--expected-version", "1", "--temperature", "1.5"]),
            0,
        )
        # Stale expected_version returns exit code 2
        self.assertEqual(
            cli_main(["--db-path", str(db_path), "contract-publish", "--expected-version", "1", "--temperature", "1.6"]),
            2,
        )
        self.assertEqual(cli_main(["--db-path", str(db_path), "audit-verify"]), 0)
        self.assertEqual(cli_main(["--db-path", str(db_path), "audit-export", "--output", str(snap_path)]), 0)
        self.assertTrue(snap_path.is_file())
        exported = json.loads(snap_path.read_text(encoding="utf-8"))
        self.assertTrue(exported["verification"]["valid"])

    def test_http_server_routes_publish_conflict_and_processing(self) -> None:
        db_path = self.tmp_dir / "http_pan.sqlite"
        engine = SugarPanEngine(db_path=db_path)
        srv = SugarPanHTTPServer(("127.0.0.1", 0), engine)
        port = srv.server_address[1]
        thread = threading.Thread(target=srv.serve_forever, daemon=True)
        thread.start()

        def _req(method: str, path: str, body: dict | None = None) -> tuple[int, dict]:
            data = json.dumps(body).encode("utf-8") if body is not None else None
            headers = {"Content-Type": "application/json"} if body is not None else {}
            req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", data=data, headers=headers, method=method)
            try:
                with urllib.request.urlopen(req, timeout=5) as resp:
                    return resp.status, json.loads(resp.read().decode("utf-8"))
            except urllib.error.HTTPError as err:
                return err.code, json.loads(err.read().decode("utf-8"))

        try:
            st, health = _req("GET", "/healthz")
            self.assertEqual(st, 200)
            self.assertEqual(health["status"], "ok")

            st, routes = _req("GET", "/routes")
            self.assertEqual(st, 200)
            self.assertGreaterEqual(len(routes["routes"]), 8)

            st, pub_ok = _req(
                "POST",
                "/api/contracts/publish",
                {"expected_version": 1, "policy_updates": {"calibration_temperature": 1.48}},
            )
            self.assertEqual(st, 200)
            self.assertEqual(pub_ok["contract"]["active_version"], 2)

            st, pub_conflict = _req(
                "POST",
                "/api/contracts/publish",
                {"expected_version": 1, "policy_updates": {"calibration_temperature": 1.60}},
            )
            self.assertEqual(st, 409)
            self.assertEqual(pub_conflict["error"], "STALE_CONTRACT_VERSION")

            st, dag_bad = _req(
                "POST",
                "/api/schema/check-dag",
                {"nodes": [{"name": "a", "depends_on": ["b"]}, {"name": "b", "depends_on": ["a"]}]},
            )
            self.assertEqual(st, 422)
            self.assertFalse(dag_bad["acyclic"])
        finally:
            srv.shutdown()
            srv.server_close()
            engine.close()

    def test_contract_upgrade_invalidates_bridge_and_mux_end_to_end(self) -> None:
        db_path = self.tmp_dir / "inval_e2e.sqlite"
        engine = SugarPanEngine(db_path=db_path)
        try:
            v1_hash = engine.active_contract()["config_hash"]
            engine.run_sample_file("massecuite_feature_stream.json")
            self.assertGreater(engine.schema_bridge.cache_stats()["cached_entries"], 0)

            res = engine.publish_contract(
                expected_version=1,
                policy_updates={
                    "pan_type_baselines": {
                        "C_MASSECUITE": {"high": {"brix": 89.2, "purity": 57.5, "temp_c": 73.0, "samples": 450}}
                    }
                },
            )
            v2_hash = res["contract"]["config_hash"]
            self.assertNotEqual(v1_hash, v2_hash)
            self.assertEqual(engine.schema_bridge.cache_stats()["cached_entries"], 0)
            self.assertIn(v1_hash, engine.feat_audit.superseded_hashes())
        finally:
            engine.close()

    def test_batch_invariance_through_full_engine_process_frames(self) -> None:
        db_path = self.tmp_dir / "batch_e2e.sqlite"
        engine = SugarPanEngine(db_path=db_path)
        try:
            frame_a = {
                "frame_id": "FRM-BI-1",
                "pan_id": "PAN-A1",
                "pan_type": "A_MASSECUITE",
                "brix_band": "mid",
                "frame_cutoff_ts": "2026-12-07T08:15:00Z",
                "schema_generation": "v2",
                "telemetry": [
                    {
                        "event_ts": "2026-12-07T08:14:00Z",
                        "brix_pct": 80.1,
                        "purity_pct": 85.8,
                        "vac_kpa": 84.6,
                        "temp_c": 66.8,
                        "cond_ms": 2.15,
                        "torque_pct": 0.66,
                        "refract_ok": True,
                    }
                ],
            }
            frame_b = {
                "frame_id": "FRM-BI-2",
                "pan_id": "PAN-B2",
                "pan_type": "B_MASSECUITE",
                "brix_band": "mid",
                "frame_cutoff_ts": "2026-12-07T08:25:00Z",
                "schema_generation": "v2",
                "telemetry": [
                    {
                        "event_ts": f"2026-12-07T08:1{i}:00Z",
                        "brix_pct": 79.0 + 0.4 * i,
                        "purity_pct": 73.0,
                        "vac_kpa": 83.5,
                        "temp_c": 68.0,
                        "cond_ms": 2.4,
                        "torque_pct": 0.62,
                        "refract_ok": True,
                    }
                    for i in range(6)
                ],
            }
            solo = engine.process_frames([frame_a])["results"][0]["prediction"]
            mixed = engine.process_frames([frame_a, frame_b], pad_to=10)["results"][0]["prediction"]
            for cls_name in solo["calibrated_probs"]:
                self.assertLess(
                    abs(solo["calibrated_probs"][cls_name] - mixed["calibrated_probs"][cls_name]),
                    1e-6,
                )
        finally:
            engine.close()


if __name__ == "__main__":
    unittest.main()
