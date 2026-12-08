from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

SCHEMA_GENERATIONS: tuple[str, ...] = ("v1", "v2", "v3")

CANONICAL_V3_FIELDS: tuple[str, ...] = (
    "massecuite_brix_bx",
    "apparent_purity_pct",
    "vacuum_kpa",
    "massecuite_temp_c",
    "conductivity_ms_cm",
    "supersat_ratio",
    "seed_slurry_dose_ml",
    "agitator_load_ratio",
    "crystal_nucleation_index",
)

MMHG_TO_KPA: float = 0.133322387415
REFRACT_WATER_ND20: float = 1.33299
REFRACT_BRIX_SLOPE: float = 573.2


class SchemaCycleError(ValueError):
    """Raised when feature lineage dependencies contain a cycle or self-reference."""

    def __init__(self, cycle_path: list[str]) -> None:
        self.cycle_path = list(cycle_path)
        joined = " -> ".join(self.cycle_path)
        super().__init__(f"Feature lineage cycle detected: {joined}")


@dataclass(frozen=True)
class FeatureLineageNode:
    name: str
    depends_on: tuple[str, ...] = ()
    generation: str = "v3"
    formula_tag: str = "direct"


@dataclass(frozen=True)
class SchemaGenerationSpec:
    generation: str
    field_aliases: dict[str, str]
    defaults: dict[str, float]


@dataclass(frozen=True)
class LineageCheckResult:
    acyclic: bool
    topological_order: tuple[str, ...]
    cycle_path: tuple[str, ...]
    node_count: int


@dataclass
class BridgeCacheStats:
    active_config_hash: str
    hits: int = 0
    misses: int = 0
    invalidations: int = 0
    cached_entries: int = 0


@dataclass
class BridgedFeatureRecord:
    source_generation: str
    target_generation: str
    config_hash: str
    cache_hit: bool
    features: dict[str, float]
    lineage_order: tuple[str, ...] = ()
    bridging_notes: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "source_generation": self.source_generation,
            "target_generation": self.target_generation,
            "config_hash": self.config_hash,
            "cache_hit": self.cache_hit,
            "features": dict(self.features),
            "lineage_order": list(self.lineage_order),
            "bridging_notes": list(self.bridging_notes),
        }
