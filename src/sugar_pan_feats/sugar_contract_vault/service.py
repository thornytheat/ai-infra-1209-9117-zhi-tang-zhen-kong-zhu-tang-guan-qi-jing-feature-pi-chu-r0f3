from __future__ import annotations

import hashlib
import json
import sqlite3
from datetime import datetime, timezone
from typing import Any

from sugar_pan_feats.brix_schema_bridge.service import BrixSchemaBridgeService
from sugar_pan_feats.pan_feat_audit.service import PanFeatAuditService
from sugar_pan_feats.refract_outage_mux.service import RefractOutageMuxService
from sugar_pan_feats.sugar_wal_store import SugarWalStore

from .contracts import (
    CONTRACT_KEY_DEFAULT,
    ContractPolicySpec,
    ContractPublishRequest,
    ContractRollbackRequest,
    ContractVersionRecord,
    InvalidationBroadcast,
    OptimisticLockConflictError,
)


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class SugarContractVaultService:
    """SQLite WAL optimistic-lock contract vault broadcasting config_hash invalidations."""

    def __init__(
        self,
        store: SugarWalStore,
        schema_bridge: BrixSchemaBridgeService | None = None,
        outage_mux: RefractOutageMuxService | None = None,
        feat_audit: PanFeatAuditService | None = None,
    ) -> None:
        self._store = store
        self._schema_bridge = schema_bridge
        self._outage_mux = outage_mux
        self._feat_audit = feat_audit

    def attach_subscribers(
        self,
        schema_bridge: BrixSchemaBridgeService | None = None,
        outage_mux: RefractOutageMuxService | None = None,
        feat_audit: PanFeatAuditService | None = None,
    ) -> None:
        if schema_bridge is not None:
            self._schema_bridge = schema_bridge
        if outage_mux is not None:
            self._outage_mux = outage_mux
        if feat_audit is not None:
            self._feat_audit = feat_audit

    @staticmethod
    def compute_config_hash(policy_dict: dict[str, Any]) -> str:
        canonical = json.dumps(policy_dict, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]

    @staticmethod
    def _coerce_policy_dict(policy_spec: ContractPolicySpec | dict[str, Any]) -> dict[str, Any]:
        if isinstance(policy_spec, ContractPolicySpec):
            return {
                "schema_generation": policy_spec.schema_generation,
                "supersat_metastable_zone": dict(policy_spec.supersat_metastable_zone),
                "pan_type_baselines": dict(policy_spec.pan_type_baselines),
                "drift_bins": dict(policy_spec.drift_bins),
                "calibration_temperature": float(policy_spec.calibration_temperature),
                "ood_energy_threshold": float(policy_spec.ood_energy_threshold),
            }
        normalized = dict(policy_spec)
        normalized.setdefault("schema_generation", "v3")
        return normalized

    def _broadcast_invalidation(
        self,
        contract_key: str,
        old_hash: str,
        new_hash: str,
        policy_dict: dict[str, Any],
    ) -> InvalidationBroadcast:
        targets: list[str] = []
        evicted_counts: dict[str, int] = {}

        if self._schema_bridge is not None:
            targets.append("brix_schema_bridge")
            evicted_counts["brix_schema_bridge"] = self._schema_bridge.on_config_invalidated(old_hash, new_hash)

        if self._outage_mux is not None:
            targets.append("refract_outage_mux")
            baselines = policy_dict.get("pan_type_baselines") or None
            evicted_counts["refract_outage_mux"] = self._outage_mux.on_config_invalidated(
                old_hash,
                new_hash,
                updated_baselines=baselines,
            )

        if self._feat_audit is not None:
            targets.append("pan_feat_audit")
            self._feat_audit.on_config_invalidated(old_hash, new_hash)
            evicted_counts["pan_feat_audit"] = 1

        event_rec = self._store.append_invalidation_event(
            contract_key=contract_key,
            old_hash=old_hash,
            new_hash=new_hash,
            targets=targets,
        )
        return InvalidationBroadcast(
            contract_key=contract_key,
            old_hash=old_hash,
            new_hash=new_hash,
            target_subsystems=tuple(targets),
            evicted_counts=evicted_counts,
            emitted_at=str(event_rec["emitted_at"]),
        )

    def seed_initial_contract(
        self,
        policy_spec: ContractPolicySpec | dict[str, Any],
        contract_key: str = CONTRACT_KEY_DEFAULT,
        actor: str = "system_seed",
        reason: str = "initial_seed",
    ) -> ContractVersionRecord:
        policy_dict = self._coerce_policy_dict(policy_spec)
        schema_gen = str(policy_dict.get("schema_generation", "v3"))
        cfg_hash = self.compute_config_hash(policy_dict)
        policy_json = json.dumps(policy_dict, sort_keys=True, ensure_ascii=False)
        now_ts = _utc_now()

        def _tx(conn: sqlite3.Connection) -> ContractVersionRecord:
            existing = conn.execute(
                "SELECT contract_key, active_version, schema_generation, config_hash, policy_json, updated_at "
                "FROM pan_contract_editions WHERE contract_key = ?;",
                (contract_key,),
            ).fetchone()
            if existing is not None:
                return ContractVersionRecord(
                    contract_key=str(existing["contract_key"]),
                    active_version=int(existing["active_version"]),
                    schema_generation=str(existing["schema_generation"]),
                    config_hash=str(existing["config_hash"]),
                    policy=json.loads(str(existing["policy_json"])),
                    updated_at=str(existing["updated_at"]),
                )
            conn.execute(
                """
                INSERT INTO pan_contract_editions (
                    contract_key, active_version, schema_generation, config_hash, policy_json, updated_at
                ) VALUES (?, 1, ?, ?, ?, ?);
                """,
                (contract_key, schema_gen, cfg_hash, policy_json, now_ts),
            )
            conn.execute(
                """
                INSERT INTO pan_contract_history (
                    contract_key, version, schema_generation, config_hash, action, actor, reason, policy_json, created_at
                ) VALUES (?, 1, ?, ?, 'SEED', ?, ?, ?, ?);
                """,
                (contract_key, schema_gen, cfg_hash, actor, reason, policy_json, now_ts),
            )
            return ContractVersionRecord(
                contract_key=contract_key,
                active_version=1,
                schema_generation=schema_gen,
                config_hash=cfg_hash,
                policy=policy_dict,
                updated_at=now_ts,
            )

        rec = self._store.run_immediate_tx(_tx)
        if rec.policy.get("pan_type_baselines"):
            self._store.upsert_refract_baselines(rec.policy["pan_type_baselines"], rec.config_hash)
        # Ensure subscribers start aligned with active config_hash
        self._broadcast_invalidation(contract_key, "", rec.config_hash, rec.policy)
        return rec

    def publish_contract(
        self,
        request: ContractPublishRequest,
    ) -> tuple[ContractVersionRecord, InvalidationBroadcast]:
        policy_dict = self._coerce_policy_dict(request.policy_spec)
        schema_gen = str(policy_dict.get("schema_generation", "v3"))
        new_hash = self.compute_config_hash(policy_dict)
        policy_json = json.dumps(policy_dict, sort_keys=True, ensure_ascii=False)
        now_ts = _utc_now()

        def _tx(conn: sqlite3.Connection) -> tuple[ContractVersionRecord, str]:
            row = conn.execute(
                "SELECT active_version, config_hash FROM pan_contract_editions WHERE contract_key = ?;",
                (request.contract_key,),
            ).fetchone()
            if row is None:
                raise KeyError(f"Contract '{request.contract_key}' does not exist")
            actual_ver = int(row["active_version"])
            old_hash = str(row["config_hash"])
            if actual_ver != request.expected_version:
                raise OptimisticLockConflictError(
                    contract_key=request.contract_key,
                    expected_version=request.expected_version,
                    actual_version=actual_ver,
                )
            next_ver = actual_ver + 1
            conn.execute(
                """
                UPDATE pan_contract_editions
                SET active_version = ?, schema_generation = ?, config_hash = ?, policy_json = ?, updated_at = ?
                WHERE contract_key = ?;
                """,
                (next_ver, schema_gen, new_hash, policy_json, now_ts, request.contract_key),
            )
            conn.execute(
                """
                INSERT INTO pan_contract_history (
                    contract_key, version, schema_generation, config_hash, action, actor, reason, policy_json, created_at
                ) VALUES (?, ?, ?, ?, 'PUBLISH', ?, ?, ?, ?);
                """,
                (request.contract_key, next_ver, schema_gen, new_hash, request.actor, request.reason, policy_json, now_ts),
            )
            return (
                ContractVersionRecord(
                    contract_key=request.contract_key,
                    active_version=next_ver,
                    schema_generation=schema_gen,
                    config_hash=new_hash,
                    policy=policy_dict,
                    updated_at=now_ts,
                ),
                old_hash,
            )

        record, old_hash = self._store.run_immediate_tx(_tx)
        if policy_dict.get("pan_type_baselines"):
            self._store.upsert_refract_baselines(policy_dict["pan_type_baselines"], new_hash)
        broadcast = self._broadcast_invalidation(request.contract_key, old_hash, new_hash, policy_dict)
        return record, broadcast

    def rollback_contract(
        self,
        request: ContractRollbackRequest,
    ) -> tuple[ContractVersionRecord, InvalidationBroadcast]:
        now_ts = _utc_now()

        def _tx(conn: sqlite3.Connection) -> tuple[ContractVersionRecord, str]:
            cur_row = conn.execute(
                "SELECT active_version, config_hash FROM pan_contract_editions WHERE contract_key = ?;",
                (request.contract_key,),
            ).fetchone()
            if cur_row is None:
                raise KeyError(f"Contract '{request.contract_key}' does not exist")
            actual_ver = int(cur_row["active_version"])
            old_hash = str(cur_row["config_hash"])
            if actual_ver != request.expected_version:
                raise OptimisticLockConflictError(
                    contract_key=request.contract_key,
                    expected_version=request.expected_version,
                    actual_version=actual_ver,
                )
            hist_row = conn.execute(
                "SELECT schema_generation, config_hash, policy_json FROM pan_contract_history "
                "WHERE contract_key = ? AND version = ?;",
                (request.contract_key, request.target_version),
            ).fetchone()
            if hist_row is None:
                raise ValueError(
                    f"Target version {request.target_version} not found for contract '{request.contract_key}'"
                )

            target_gen = str(hist_row["schema_generation"])
            target_hash = str(hist_row["config_hash"])
            target_policy_json = str(hist_row["policy_json"])
            target_policy = json.loads(target_policy_json)
            next_ver = actual_ver + 1

            conn.execute(
                """
                UPDATE pan_contract_editions
                SET active_version = ?, schema_generation = ?, config_hash = ?, policy_json = ?, updated_at = ?
                WHERE contract_key = ?;
                """,
                (next_ver, target_gen, target_hash, target_policy_json, now_ts, request.contract_key),
            )
            conn.execute(
                """
                INSERT INTO pan_contract_history (
                    contract_key, version, schema_generation, config_hash, action, actor, reason, policy_json, created_at
                ) VALUES (?, ?, ?, ?, 'ROLLBACK', ?, ?, ?, ?);
                """,
                (
                    request.contract_key,
                    next_ver,
                    target_gen,
                    target_hash,
                    request.actor,
                    f"{request.reason} (to v{request.target_version})",
                    target_policy_json,
                    now_ts,
                ),
            )
            return (
                ContractVersionRecord(
                    contract_key=request.contract_key,
                    active_version=next_ver,
                    schema_generation=target_gen,
                    config_hash=target_hash,
                    policy=target_policy,
                    updated_at=now_ts,
                ),
                old_hash,
            )

        record, old_hash = self._store.run_immediate_tx(_tx)
        if record.policy.get("pan_type_baselines"):
            self._store.upsert_refract_baselines(record.policy["pan_type_baselines"], record.config_hash)
        broadcast = self._broadcast_invalidation(request.contract_key, old_hash, record.config_hash, record.policy)
        return record, broadcast

    def get_active_contract(self, contract_key: str = CONTRACT_KEY_DEFAULT) -> ContractVersionRecord:
        row = self._store.query_one(
            "SELECT contract_key, active_version, schema_generation, config_hash, policy_json, updated_at "
            "FROM pan_contract_editions WHERE contract_key = ?;",
            (contract_key,),
        )
        if row is None:
            raise KeyError(f"Contract '{contract_key}' does not exist")
        return ContractVersionRecord(
            contract_key=str(row["contract_key"]),
            active_version=int(row["active_version"]),
            schema_generation=str(row["schema_generation"]),
            config_hash=str(row["config_hash"]),
            policy=json.loads(str(row["policy_json"])),
            updated_at=str(row["updated_at"]),
        )

    def list_history(self, contract_key: str = CONTRACT_KEY_DEFAULT) -> list[dict[str, Any]]:
        return self._store.query_all(
            "SELECT history_id, contract_key, version, schema_generation, config_hash, action, actor, reason, created_at "
            "FROM pan_contract_history WHERE contract_key = ? ORDER BY version ASC;",
            (contract_key,),
        )

    def list_invalidation_events(self, contract_key: str = CONTRACT_KEY_DEFAULT) -> list[dict[str, Any]]:
        rows = self._store.query_all(
            "SELECT event_id, contract_key, old_hash, new_hash, target_subsystems, emitted_at "
            "FROM pan_invalidation_events WHERE contract_key = ? ORDER BY event_id ASC;",
            (contract_key,),
        )
        for row in rows:
            row["target_subsystems"] = json.loads(str(row["target_subsystems"]))
        return rows
