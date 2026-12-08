import json
import tempfile
import unittest
from pathlib import Path

from sugar_pan_feats.pan_feat_audit.contracts import GENESIS_HASH, AuditTamperError
from sugar_pan_feats.pan_feat_audit.service import PanFeatAuditService
from sugar_pan_feats.sugar_wal_store import SugarWalStore


class TestPanFeatAudit(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "audit_test.sqlite"
        self.store = SugarWalStore(self.db_path)
        self.audit = PanFeatAuditService(store=self.store, initial_config_hash="cfg-alpha")

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_hash_chain_links_sequentially_from_genesis(self) -> None:
        e1 = self.audit.record_frame_provenance(
            "FRM-1", "PAN-A1", "cfg-alpha", "TIER_1_LIVE_SENSOR", ["REFRACT_LIVE_OK"], "SEED_SLURRY_NOW", False, "dig1"
        )
        e2 = self.audit.record_frame_provenance(
            "FRM-2", "PAN-B2", "cfg-alpha", "TIER_2_RECENT_PAN_WINDOW", ["REFRACT_DROPOUT_ZERO"], "HOLD_CONCENTRATE", False, "dig2"
        )
        self.assertEqual(e1.prev_hash, GENESIS_HASH)
        self.assertEqual(e2.prev_hash, e1.record_hash)
        ver = self.audit.verify_chain(raise_on_tamper=True)
        self.assertTrue(ver.valid)
        self.assertEqual(ver.total_entries, 2)
        self.assertEqual(ver.head_hash, e2.record_hash)

    def test_tamper_detection_catches_mutated_row(self) -> None:
        self.audit.record_frame_provenance(
            "FRM-1", "PAN-A1", "cfg-alpha", "TIER_1_LIVE_SENSOR", ["REFRACT_LIVE_OK"], "SEED_SLURRY_NOW", False, "dig1"
        )
        e2 = self.audit.record_frame_provenance(
            "FRM-2", "PAN-B2", "cfg-alpha", "TIER_3_PAN_TYPE_BASELINE", ["REFRACT_DROPOUT_ZERO"], "HOLD_CONCENTRATE", False, "dig2"
        )
        self.audit.tamper_entry_for_test(e2.seq_no, "FRM-TAMPERED")
        ver = self.audit.verify_chain(raise_on_tamper=False)
        self.assertFalse(ver.valid)
        self.assertIn(e2.seq_no, ver.broken_seq_nos)
        with self.assertRaises(AuditTamperError):
            self.audit.verify_chain(raise_on_tamper=True)

    def test_config_invalidation_marks_superseded_hash_and_appends_rotation_entry(self) -> None:
        self.audit.record_frame_provenance(
            "FRM-PRE", "PAN-A1", "cfg-alpha", "TIER_1_LIVE_SENSOR", ["REFRACT_LIVE_OK"], "SEED_SLURRY_NOW", False, "dig1"
        )
        rot = self.audit.on_config_invalidated("cfg-alpha", "cfg-beta")
        self.assertEqual(rot.config_hash, "cfg-beta")
        self.assertEqual(self.audit.active_config_hash(), "cfg-beta")
        self.assertIn("cfg-alpha", self.audit.superseded_hashes())
        self.audit.record_frame_provenance(
            "FRM-POST", "PAN-A1", "cfg-beta", "TIER_1_LIVE_SENSOR", ["REFRACT_LIVE_OK"], "SEED_SLURRY_NOW", False, "dig2"
        )
        alpha_entries = self.audit.list_entries(config_hash_filter="cfg-alpha")
        beta_entries = self.audit.list_entries(config_hash_filter="cfg-beta")
        self.assertEqual(len(alpha_entries), 1)
        self.assertEqual(len(beta_entries), 2)

    def test_atomic_snapshot_export_writes_valid_json_without_leftover_temps(self) -> None:
        self.audit.record_frame_provenance(
            "FRM-EXP", "PAN-R1", "cfg-alpha", "TIER_1_LIVE_SENSOR", ["REFRACT_LIVE_OK"], "SEED_SLURRY_NOW", False, "digexp"
        )
        out_file = Path(self._tmp.name) / "exports" / "audit_snap.json"
        snap = self.audit.export_snapshot_atomic(out_file)
        self.assertTrue(out_file.is_file())
        self.assertEqual(snap.entry_count, 1)
        self.assertTrue(snap.chain_valid)
        leftovers = list(out_file.parent.glob("*.tmp"))
        self.assertEqual(leftovers, [])
        loaded = json.loads(out_file.read_text(encoding="utf-8"))
        self.assertTrue(loaded["verification"]["valid"])
        self.assertEqual(loaded["entries"][0]["frame_id"], "FRM-EXP")

    def test_detached_in_memory_audit_mode_also_verifies(self) -> None:
        mem_audit = PanFeatAuditService(store=None, initial_config_hash="mem-cfg")
        mem_audit.record_frame_provenance(
            "FRM-M1", "PAN-A1", "mem-cfg", "TIER_1_LIVE_SENSOR", ["REFRACT_LIVE_OK"], "HOLD_CONCENTRATE", False, "dm1"
        )
        mem_audit.tamper_entry_for_test(1, "FRM-MUTATED")
        self.assertFalse(mem_audit.verify_chain().valid)

    def test_empty_chain_verification_is_valid(self) -> None:
        ver = self.audit.verify_chain()
        self.assertTrue(ver.valid)
        self.assertEqual(ver.total_entries, 0)
        self.assertEqual(ver.head_hash, GENESIS_HASH)


if __name__ == "__main__":
    unittest.main()
