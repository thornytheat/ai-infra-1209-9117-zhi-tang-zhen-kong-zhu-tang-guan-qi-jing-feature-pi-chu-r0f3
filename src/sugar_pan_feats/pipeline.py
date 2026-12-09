from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
from typing import Any

from sugar_pan_feats.brix_schema_bridge.service import BrixSchemaBridgeService
from sugar_pan_feats.crystal_drift_probe.service import CrystalDriftProbeService
from sugar_pan_feats.microbatch_framer.service import MicroBatchFramerService
from sugar_pan_feats.pan_feat_audit.service import PanFeatAuditService
from sugar_pan_feats.pan_stream_guard.service import PanStreamGuardService
from sugar_pan_feats.refract_outage_mux.service import RefractOutageMuxService
from sugar_pan_feats.seedpan_batch_packer.contracts import HelmholtzCalibrationConfig, PanSequenceSample
from sugar_pan_feats.seedpan_batch_packer.service import SeedpanBatchPackerService
from sugar_pan_feats.sugar_contract_vault.contracts import (
    CONTRACT_KEY_DEFAULT,
    ContractPublishRequest,
    ContractRollbackRequest,
)
from sugar_pan_feats.sugar_contract_vault.service import SugarContractVaultService
from sugar_pan_feats.sugar_wal_store import SugarWalStore
from sugar_pan_feats.supersat_welford_stat.service import SupersatWelfordStatService


def _project_root() -> Path:
    return Path(__file__).resolve().parents[2]


class SugarPanEngine:
    """End-to-end orchestrator connecting all 8 vacuum-pan seeding feature subsystems."""

    def __init__(
        self,
        db_path: str | Path | None = None,
        policy_path: str | Path | None = None,
        seed_path: str | Path | None = None,
    ) -> None:
        root = _project_root()
        eff_db = Path(db_path or os.environ.get("SUGAR_PAN_DB_PATH") or (root / "data" / "sugar_pan_state.sqlite"))
        eff_policy = Path(policy_path or os.environ.get("SUGAR_PAN_POLICY_PATH") or (root / "configs" / "vacuum_pan_policy.json"))
        eff_seed = Path(seed_path or os.environ.get("SUGAR_PAN_SEED_PATH") or (root / "configs" / "brix_contract_seed.json"))

        self.policy = self._load_json(eff_policy)
        self.seed_config = self._load_json(eff_seed)
        self.store = SugarWalStore(eff_db)

        self.stream_guard = PanStreamGuardService(
            default_window_seconds=int(self.policy.get("window_seconds", 900))
        )
        self.welford_stat = SupersatWelfordStatService()
        self.schema_bridge = BrixSchemaBridgeService()
        bounds = self.policy.get("refractometer_bounds", {})
        self.outage_mux = RefractOutageMuxService(
            baselines_by_pan_type=self.policy.get("pan_type_baselines", {}),
            brix_min=float(bounds.get("brix_min", 35.0)),
            brix_max=float(bounds.get("brix_max", 96.0)),
            max_heartbeat_age_sec=float(bounds.get("max_heartbeat_age_sec", 180.0)),
        )
        locked_stats = self.welford_stat.build_stats_from_policy(
            self.policy.get("welford_reference_stats", {})
        )
        cal_cfg = self.policy.get("calibration", {})
        self.batch_packer = SeedpanBatchPackerService(
            locked_stats=locked_stats,
            calibration=HelmholtzCalibrationConfig(
                temperature=float(cal_cfg.get("temperature", 1.35)),
                ood_energy_threshold=float(cal_cfg.get("ood_energy_threshold", -0.45)),
                ood_distance_threshold=float(cal_cfg.get("ood_distance_threshold", 6.5)),
            ),
        )
        self.feat_audit = PanFeatAuditService(store=self.store)
        self.contract_vault = SugarContractVaultService(
            store=self.store,
            schema_bridge=self.schema_bridge,
            outage_mux=self.outage_mux,
            feat_audit=self.feat_audit,
        )
        self.drift_probe = CrystalDriftProbeService()

        initial_policy_payload = {
            "schema_generation": self.seed_config.get("schema_generation", self.policy.get("schema_generation", "v3")),
            "supersat_metastable_zone": self.seed_config.get("supersat_metastable_zone", {}),
            "pan_type_baselines": self.policy.get("pan_type_baselines", {}),
            "drift_bins": self.policy.get("drift_bins", {}),
            "calibration_temperature": float(cal_cfg.get("temperature", 1.35)),
            "ood_energy_threshold": float(cal_cfg.get("ood_energy_threshold", -0.45)),
        }
        self.contract_key = str(self.seed_config.get("contract_key", CONTRACT_KEY_DEFAULT))
        self.contract_vault.seed_initial_contract(
            policy_spec=initial_policy_payload,
            contract_key=self.contract_key,
            actor=str(self.seed_config.get("actor", "system_seed")),
            reason=str(self.seed_config.get("reason", "initial_seed")),
        )

        # Variable-length cross-generation micro-batch merge framing entry.
        self.microbatch = MicroBatchFramerService(self)

    @staticmethod
    def _load_json(path: Path) -> dict[str, Any]:
        if not path.is_file():
            return {}
        return json.loads(path.read_text(encoding="utf-8"))

    def active_contract(self) -> dict[str, Any]:
        return self.contract_vault.get_active_contract(self.contract_key).to_dict()

    def process_frames(
        self,
        frames: list[dict[str, Any]],
        pad_to: int | None = None,
        kernel: str = "compact",
        audit_batch: bool = False,
    ) -> dict[str, Any]:
        contract = self.contract_vault.get_active_contract(self.contract_key)
        cfg_hash = contract.config_hash
        lineage_nodes = self.seed_config.get("feature_lineage")

        frame_artifacts: list[dict[str, Any]] = []
        sequence_samples: list[PanSequenceSample] = []

        for frame_spec in frames:
            guarded = self.stream_guard.assemble_frame(
                frame_id=str(frame_spec["frame_id"]),
                pan_id=str(frame_spec["pan_id"]),
                pan_type=str(frame_spec["pan_type"]),
                frame_cutoff_ts=str(frame_spec["frame_cutoff_ts"]),
                telemetry_events=list(frame_spec.get("telemetry", [])),
                lab_assays=list(frame_spec.get("lab_assays", [])),
                brix_band=str(frame_spec.get("brix_band", "mid")),
                schema_generation=str(frame_spec.get("schema_generation", "v3")),
                window_seconds=(
                    int(frame_spec["window_seconds"])
                    if frame_spec.get("window_seconds") is not None
                    else None
                ),
            )

            step_vectors: list[dict[str, float]] = []
            last_mux = None
            last_bridged = None
            telemetry_rows = guarded.valid_telemetry or [{}]

            for idx, row in enumerate(telemetry_rows):
                recent_slice = telemetry_rows[:idx]
                mux_res = self.outage_mux.resolve_brix(
                    pan_id=guarded.pan_id,
                    pan_type=guarded.pan_type,
                    brix_band=guarded.brix_band,
                    latest_reading=row if row else None,
                    recent_window=recent_slice,
                    config_hash=cfg_hash,
                )
                # Micro-batch frames may mix generations message-by-message; the
                # private ``_schema_generation`` marker is stripped by the bridge
                # fingerprint and defaults to the frame-level generation.
                row_generation = str(row.get("_schema_generation") or guarded.schema_generation)
                bridged = self.schema_bridge.bridge_to_v3(
                    raw_record=row,
                    source_generation=row_generation,
                    resolved_brix_override=mux_res.resolved_brix_bx,
                    purity_override=guarded.historical_purity_pct,
                    lineage_nodes=lineage_nodes,
                    config_hash=cfg_hash,
                )
                step_vectors.append(bridged.features)
                last_mux = mux_res
                last_bridged = bridged

            norm_vec = self.welford_stat.standardize_record(
                last_bridged.features if last_bridged else {},
                self.batch_packer.locked_stats,
            )
            sequence_samples.append(
                PanSequenceSample(
                    sample_id=guarded.frame_id,
                    pan_id=guarded.pan_id,
                    steps=tuple(step_vectors),
                )
            )
            frame_artifacts.append(
                {
                    "guarded": guarded,
                    "mux": last_mux,
                    "bridged": last_bridged,
                    "standardized": norm_vec,
                }
            )

        batch_report = self.batch_packer.score_samples(
            sequence_samples, pad_to=pad_to, kernel=kernel
        )
        results: list[dict[str, Any]] = []
        audit_requests: list[dict[str, Any]] = []
        feature_digests: list[str] = []

        for art, pred in zip(frame_artifacts, batch_report.predictions):
            guarded = art["guarded"]
            mux = art["mux"]
            bridged = art["bridged"]
            std_vec = art["standardized"]

            feat_json = json.dumps(bridged.features, sort_keys=True, separators=(",", ":"))
            feat_digest = hashlib.sha256(feat_json.encode("utf-8")).hexdigest()[:16]
            feature_digests.append(feat_digest)
            audit_requests.append(
                {
                    "frame_id": guarded.frame_id,
                    "pan_id": guarded.pan_id,
                    "config_hash": cfg_hash,
                    "fallback_tier": mux.fallback_tier,
                    "degradation_codes": mux.degradation_codes,
                    "recommended_action": pred.recommended_action,
                    "is_ood": pred.is_ood,
                    "feature_digest": feat_digest,
                }
            )

        audit_entries_by_frame: dict[str, Any] = {}
        if audit_batch and audit_requests:
            batch_entries = self.feat_audit.record_frame_provenance_batch(audit_requests)
            audit_entries_by_frame = {entry.frame_id: entry for entry in batch_entries}
        else:
            for req in audit_requests:
                entry = self.feat_audit.record_frame_provenance(**req)
                audit_entries_by_frame[req["frame_id"]] = entry

        for art, pred, feat_digest in zip(frame_artifacts, batch_report.predictions, feature_digests):
            guarded = art["guarded"]
            mux = art["mux"]
            bridged = art["bridged"]
            std_vec = art["standardized"]
            audit_entry = audit_entries_by_frame[guarded.frame_id]
            results.append(
                {
                    "frame_id": guarded.frame_id,
                    "pan_id": guarded.pan_id,
                    "pan_type": guarded.pan_type,
                    "config_hash": cfg_hash,
                    "stream_guard": guarded.to_dict(),
                    "refract_fallback": mux.to_dict(),
                    "bridged_v3": bridged.to_dict(),
                    "standardized": std_vec.to_dict(),
                    "prediction": pred.to_dict(),
                    "feature_digest": feat_digest,
                    "audit_seq_no": audit_entry.seq_no,
                    "audit_record_hash": audit_entry.record_hash,
                }
            )

        return {
            "active_version": contract.active_version,
            "config_hash": cfg_hash,
            "batch_size": batch_report.batch_size,
            "max_seq_len": batch_report.max_seq_len,
            "ood_rejected_count": batch_report.ood_rejected_count,
            "kernel": kernel,
            "audit_mode": "batch" if audit_batch else "per_frame",
            "results": results,
            "storage": self.store.storage_status(),
        }

    def publish_contract(
        self,
        expected_version: int,
        policy_updates: dict[str, Any],
        actor: str = "sugar_boiler_lead",
        reason: str = "contract_upgrade",
    ) -> dict[str, Any]:
        current = self.contract_vault.get_active_contract(self.contract_key)
        merged_policy = dict(current.policy)
        merged_policy.update(policy_updates)
        record, broadcast = self.contract_vault.publish_contract(
            ContractPublishRequest(
                contract_key=self.contract_key,
                expected_version=expected_version,
                policy_spec=merged_policy,
                actor=actor,
                reason=reason,
            )
        )
        self.batch_packer.update_calibration(
            HelmholtzCalibrationConfig(
                temperature=float(record.policy.get("calibration_temperature", 1.35)),
                ood_energy_threshold=float(record.policy.get("ood_energy_threshold", -0.45)),
                ood_distance_threshold=float(self.policy.get("calibration", {}).get("ood_distance_threshold", 6.5)),
            )
        )
        return {
            "contract": record.to_dict(),
            "invalidation": broadcast.to_dict(),
        }

    def rollback_contract(
        self,
        expected_version: int,
        target_version: int,
        actor: str = "sugar_boiler_lead",
        reason: str = "rollback_contract",
    ) -> dict[str, Any]:
        record, broadcast = self.contract_vault.rollback_contract(
            ContractRollbackRequest(
                contract_key=self.contract_key,
                expected_version=expected_version,
                target_version=target_version,
                actor=actor,
                reason=reason,
            )
        )
        self.batch_packer.update_calibration(
            HelmholtzCalibrationConfig(
                temperature=float(record.policy.get("calibration_temperature", 1.35)),
                ood_energy_threshold=float(record.policy.get("ood_energy_threshold", -0.45)),
                ood_distance_threshold=float(self.policy.get("calibration", {}).get("ood_distance_threshold", 6.5)),
            )
        )
        return {
            "contract": record.to_dict(),
            "invalidation": broadcast.to_dict(),
        }

    def evaluate_drift(self, bench_payload: dict[str, Any]) -> dict[str, Any]:
        contract = self.contract_vault.get_active_contract(self.contract_key)
        bins = bench_payload.get("drift_bins") or contract.policy.get("drift_bins") or self.policy.get("drift_bins", {})
        report = self.drift_probe.probe_dataset(
            reference_records=list(bench_payload.get("reference_records", [])),
            current_records=list(bench_payload.get("current_records", [])),
            drift_bins=bins,
            slice_eval=bench_payload.get("slice_eval"),
        )
        return report.to_dict()

    def run_sample_file(self, sample_name: str) -> dict[str, Any]:
        sample_path = _project_root() / "sample_data" / sample_name
        payload = self._load_json(sample_path)
        if "frames" in payload:
            return self.process_frames(list(payload["frames"]))
        return self.evaluate_drift(payload)

    def process_microbatch_payload(
        self,
        payload: Any,
        *,
        routing: str = "auto",
        kernel: str = "compact",
        bulk_audit: bool = True,
        bucket_size: int = MicroBatchFramerService.BUCKET_SIZE_DEFAULT,
        window_seconds: int | None = None,
        checkpoint_cadence_seconds: int | None = None,
        lab_assays: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """Idempotent variable-length cross-generation micro-batch framing entry."""
        if lab_assays is None and isinstance(payload, dict):
            lab_assays = payload.get("lab_assays")
        report = self.microbatch.frame_season(
            payload,
            routing=routing,
            kernel=kernel,
            bulk_audit=bulk_audit,
            bucket_size=bucket_size,
            window_seconds=window_seconds,
            checkpoint_cadence_seconds=checkpoint_cadence_seconds,
            lab_assays=list(lab_assays) if lab_assays else None,
        )
        return report.to_dict()

    def run_microbatch_file(self, input_path: str | Path) -> dict[str, Any]:
        path = Path(input_path)
        if not path.is_absolute() and not path.exists():
            candidate = _project_root() / "sample_data" / input_path
            if candidate.exists():
                path = candidate
        payload = self._load_json(path)
        return self.process_microbatch_payload(payload)

    def health_summary(self) -> dict[str, Any]:
        contract = self.contract_vault.get_active_contract(self.contract_key)
        audit = self.feat_audit.verify_chain(raise_on_tamper=False)
        return {
            "status": "ok",
            "service": "sugar-pan-feats",
            "active_version": contract.active_version,
            "schema_generation": contract.schema_generation,
            "config_hash": contract.config_hash,
            "audit_chain_valid": audit.valid,
            "audit_entries": audit.total_entries,
            "storage": self.store.storage_status(),
        }

    def close(self) -> None:
        self.store.close()
