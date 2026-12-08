import tempfile
import unittest
from pathlib import Path

from sugar_pan_feats.brix_schema_bridge.service import BrixSchemaBridgeService
from sugar_pan_feats.pan_feat_audit.service import PanFeatAuditService
from sugar_pan_feats.refract_outage_mux.service import RefractOutageMuxService
from sugar_pan_feats.sugar_contract_vault.contracts import (
    CONTRACT_KEY_DEFAULT,
    ContractPolicySpec,
    ContractPublishRequest,
    ContractRollbackRequest,
    OptimisticLockConflictError,
)
from sugar_pan_feats.sugar_contract_vault.service import SugarContractVaultService
from sugar_pan_feats.sugar_wal_store import SugarWalStore


class TestSugarContractVault(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "vault_test.sqlite"
        self.store = SugarWalStore(self.db_path)
        self.bridge = BrixSchemaBridgeService()
        self.baselines = {
            "A_MASSECUITE": {"mid": {"brix": 79.4, "purity": 85.8, "temp_c": 66.5, "samples": 680}}
        }
        self.mux = RefractOutageMuxService(self.baselines)
        self.audit = PanFeatAuditService(store=self.store)
        self.vault = SugarContractVaultService(
            store=self.store,
            schema_bridge=self.bridge,
            outage_mux=self.mux,
            feat_audit=self.audit,
        )
        self.v1_spec = ContractPolicySpec(
            schema_generation="v3",
            supersat_metastable_zone={"hold_below": 1.12, "seed_ready_max": 1.28},
            pan_type_baselines=self.baselines,
            calibration_temperature=1.35,
            ood_energy_threshold=-0.45,
        )
        self.v1_rec = self.vault.seed_initial_contract(self.v1_spec)

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_stale_expected_version_rejected_with_conflict(self) -> None:
        v2_spec = ContractPolicySpec(
            schema_generation="v3",
            supersat_metastable_zone={"hold_below": 1.14, "seed_ready_max": 1.29},
            pan_type_baselines=self.baselines,
            calibration_temperature=1.50,
            ood_energy_threshold=-0.40,
        )
        v2_rec, _ = self.vault.publish_contract(
            ContractPublishRequest(CONTRACT_KEY_DEFAULT, expected_version=1, policy_spec=v2_spec)
        )
        self.assertEqual(v2_rec.active_version, 2)

        with self.assertRaises(OptimisticLockConflictError) as ctx:
            self.vault.publish_contract(
                ContractPublishRequest(CONTRACT_KEY_DEFAULT, expected_version=1, policy_spec=v2_spec)
            )
        self.assertEqual(ctx.exception.expected_version, 1)
        self.assertEqual(ctx.exception.actual_version, 2)
        self.assertEqual(ctx.exception.error_code, "STALE_CONTRACT_VERSION")

    def test_publish_broadcasts_config_hash_invalidation_to_subscribers(self) -> None:
        # Warm caches in bridge and mux under v1 config_hash
        self.bridge.bridge_to_v3({"brix_pct": 79.4, "purity_pct": 85.8, "temp_c": 66.5}, "v2", config_hash=self.v1_rec.config_hash)
        self.mux.resolve_brix("PAN-A1", "A_MASSECUITE", "mid", None, config_hash=self.v1_rec.config_hash)
        self.assertEqual(self.bridge.cache_stats()["cached_entries"], 1)
        self.assertEqual(self.mux.snapshot().cache_entries, 1)

        new_baselines = {
            "A_MASSECUITE": {"mid": {"brix": 80.5, "purity": 86.2, "temp_c": 67.0, "samples": 900}}
        }
        v2_spec = ContractPolicySpec(
            schema_generation="v3",
            supersat_metastable_zone={"hold_below": 1.13, "seed_ready_max": 1.28},
            pan_type_baselines=new_baselines,
            calibration_temperature=1.45,
        )
        v2_rec, broadcast = self.vault.publish_contract(
            ContractPublishRequest(CONTRACT_KEY_DEFAULT, expected_version=1, policy_spec=v2_spec)
        )
        self.assertNotEqual(v2_rec.config_hash, self.v1_rec.config_hash)
        self.assertEqual(set(broadcast.target_subsystems), {"brix_schema_bridge", "refract_outage_mux", "pan_feat_audit"})
        self.assertEqual(self.bridge.cache_stats()["cached_entries"], 0)
        self.assertEqual(self.mux.snapshot().cache_entries, 0)
        self.assertEqual(self.audit.active_config_hash(), v2_rec.config_hash)
        self.assertIn(self.v1_rec.config_hash, self.audit.superseded_hashes())

    def test_rollback_restores_v1_policy_with_monotonic_version(self) -> None:
        v2_spec = ContractPolicySpec(
            schema_generation="v3",
            supersat_metastable_zone={"hold_below": 1.15, "seed_ready_max": 1.30},
            pan_type_baselines=self.baselines,
            calibration_temperature=1.60,
        )
        v2_rec, _ = self.vault.publish_contract(
            ContractPublishRequest(CONTRACT_KEY_DEFAULT, expected_version=1, policy_spec=v2_spec)
        )
        v3_rec, broadcast = self.vault.rollback_contract(
            ContractRollbackRequest(CONTRACT_KEY_DEFAULT, expected_version=2, target_version=1)
        )
        self.assertEqual(v3_rec.active_version, 3)
        self.assertEqual(v3_rec.config_hash, self.v1_rec.config_hash)
        self.assertEqual(broadcast.old_hash, v2_rec.config_hash)
        self.assertEqual(broadcast.new_hash, self.v1_rec.config_hash)

    def test_idempotent_seed_preserves_existing_contract(self) -> None:
        again = self.vault.seed_initial_contract(self.v1_spec)
        self.assertEqual(again.active_version, 1)
        self.assertEqual(again.config_hash, self.v1_rec.config_hash)

    def test_history_and_invalidation_events_persisted(self) -> None:
        v2_spec = ContractPolicySpec("v3", {"hold_below": 1.13}, self.baselines, calibration_temperature=1.4)
        self.vault.publish_contract(ContractPublishRequest(CONTRACT_KEY_DEFAULT, 1, v2_spec))
        history = self.vault.list_history(CONTRACT_KEY_DEFAULT)
        events = self.vault.list_invalidation_events(CONTRACT_KEY_DEFAULT)
        self.assertEqual([h["version"] for h in history], [1, 2])
        self.assertGreaterEqual(len(events), 2)

    def test_rollback_missing_target_or_stale_expected_version_fails(self) -> None:
        with self.assertRaises(ValueError):
            self.vault.rollback_contract(
                ContractRollbackRequest(CONTRACT_KEY_DEFAULT, expected_version=1, target_version=99)
            )
        with self.assertRaises(OptimisticLockConflictError):
            self.vault.rollback_contract(
                ContractRollbackRequest(CONTRACT_KEY_DEFAULT, expected_version=99, target_version=1)
            )


if __name__ == "__main__":
    unittest.main()
