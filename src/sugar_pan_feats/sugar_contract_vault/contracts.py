from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

CONTRACT_KEY_DEFAULT: str = "vacuum_pan_seeding_policy"

ERR_STALE_CONTRACT_VERSION = "STALE_CONTRACT_VERSION"
ERR_CONTRACT_NOT_FOUND = "CONTRACT_NOT_FOUND"
ERR_TARGET_VERSION_MISSING = "TARGET_VERSION_MISSING"


class OptimisticLockConflictError(RuntimeError):
    """Raised when a contract upgrade or rollback supplies a stale expected_version."""

    def __init__(self, contract_key: str, expected_version: int, actual_version: int) -> None:
        self.contract_key = contract_key
        self.expected_version = expected_version
        self.actual_version = actual_version
        self.error_code = ERR_STALE_CONTRACT_VERSION
        super().__init__(
            f"Optimistic lock conflict on '{contract_key}': expected version {expected_version}, "
            f"actual version {actual_version}"
        )


@dataclass(frozen=True)
class ContractPolicySpec:
    schema_generation: str
    supersat_metastable_zone: dict[str, float]
    pan_type_baselines: dict[str, dict[str, dict[str, Any]]] = field(default_factory=dict)
    drift_bins: dict[str, list[float]] = field(default_factory=dict)
    calibration_temperature: float = 1.35
    ood_energy_threshold: float = -0.45


@dataclass(frozen=True)
class ContractPublishRequest:
    contract_key: str
    expected_version: int
    policy_spec: ContractPolicySpec | dict[str, Any]
    actor: str = "sugar_boiler_lead"
    reason: str = "policy_update"


@dataclass(frozen=True)
class ContractRollbackRequest:
    contract_key: str
    expected_version: int
    target_version: int
    actor: str = "sugar_boiler_lead"
    reason: str = "emergency_rollback"


@dataclass(frozen=True)
class ContractVersionRecord:
    contract_key: str
    active_version: int
    schema_generation: str
    config_hash: str
    policy: dict[str, Any]
    updated_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "contract_key": self.contract_key,
            "active_version": self.active_version,
            "schema_generation": self.schema_generation,
            "config_hash": self.config_hash,
            "policy": dict(self.policy),
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True)
class InvalidationBroadcast:
    contract_key: str
    old_hash: str
    new_hash: str
    target_subsystems: tuple[str, ...]
    evicted_counts: dict[str, int]
    emitted_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "contract_key": self.contract_key,
            "old_hash": self.old_hash,
            "new_hash": self.new_hash,
            "target_subsystems": list(self.target_subsystems),
            "evicted_counts": dict(self.evicted_counts),
            "emitted_at": self.emitted_at,
        }
