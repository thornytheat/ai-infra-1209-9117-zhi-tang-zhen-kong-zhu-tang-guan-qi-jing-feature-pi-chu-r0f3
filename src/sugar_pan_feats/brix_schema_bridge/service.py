from __future__ import annotations

import hashlib
import json
import threading
from typing import Any

from .contracts import (
    MMHG_TO_KPA,
    REFRACT_BRIX_SLOPE,
    REFRACT_WATER_ND20,
    SCHEMA_GENERATIONS,
    BridgeCacheStats,
    BridgedFeatureRecord,
    FeatureLineageNode,
    LineageCheckResult,
    SchemaCycleError,
)


class BrixSchemaBridgeService:
    """Multi-generation (v1->v2->v3) massecuite schema adapter with DAG cycle checks and config_hash cache."""

    def __init__(self, initial_config_hash: str = "seed-v1") -> None:
        self._config_hash = initial_config_hash
        self._lock = threading.RLock()
        self._cache: dict[tuple[str, str, str], dict[str, Any]] = {}
        self._lineage_check_cache: dict[tuple[Any, ...], LineageCheckResult] = {}
        self._stats = BridgeCacheStats(active_config_hash=initial_config_hash)
        self._default_lineage: list[FeatureLineageNode] = [
            FeatureLineageNode("massecuite_brix_bx", (), "v3", "brix_input"),
            FeatureLineageNode("apparent_purity_pct", (), "v3", "purity_input"),
            FeatureLineageNode("massecuite_temp_c", (), "v3", "temp_input"),
            FeatureLineageNode("vacuum_kpa", (), "v3", "vacuum_input"),
            FeatureLineageNode("conductivity_ms_cm", (), "v3", "cond_input"),
            FeatureLineageNode("agitator_load_ratio", (), "v3", "load_input"),
            FeatureLineageNode(
                "supersat_ratio",
                ("massecuite_brix_bx", "apparent_purity_pct", "massecuite_temp_c"),
                "v3",
                "vavrinecz_supersat",
            ),
            FeatureLineageNode(
                "crystal_nucleation_index",
                ("supersat_ratio", "conductivity_ms_cm", "agitator_load_ratio"),
                "v3",
                "nucleation_composite",
            ),
        ]

    @property
    def active_config_hash(self) -> str:
        with self._lock:
            return self._config_hash

    def cache_stats(self) -> dict[str, Any]:
        with self._lock:
            return {
                "active_config_hash": self._stats.active_config_hash,
                "hits": self._stats.hits,
                "misses": self._stats.misses,
                "invalidations": self._stats.invalidations,
                "cached_entries": len(self._cache),
            }

    def on_config_invalidated(self, old_hash: str, new_hash: str) -> int:
        """Invalidate cached adapters from stale config_hash editions."""
        with self._lock:
            evicted = len(self._cache)
            self._cache.clear()
            self._config_hash = new_hash
            self._stats.active_config_hash = new_hash
            self._stats.invalidations += 1
            self._stats.cached_entries = 0
            return evicted

    def _coerce_lineage(self, nodes: list[FeatureLineageNode | dict[str, Any]] | None) -> list[FeatureLineageNode]:
        if not nodes:
            return list(self._default_lineage)
        coerced: list[FeatureLineageNode] = []
        for item in nodes:
            if isinstance(item, FeatureLineageNode):
                coerced.append(item)
            else:
                coerced.append(
                    FeatureLineageNode(
                        name=str(item["name"]),
                        depends_on=tuple(str(dep) for dep in item.get("depends_on", [])),
                        generation=str(item.get("generation", "v3")),
                        formula_tag=str(item.get("formula_tag", "custom")),
                    )
                )
        return coerced

    @staticmethod
    def _lineage_cache_key(nodes: list[FeatureLineageNode | dict[str, Any]] | None) -> tuple[Any, ...]:
        """Cheap structural signature over raw lineage input (no dataclass
        coercion on the hot path once the check is memoized)."""
        if nodes is None:
            return ("__default_lineage__",)
        key: list[Any] = []
        for item in nodes:
            if isinstance(item, FeatureLineageNode):
                key.append((item.name, tuple(item.depends_on), item.generation, item.formula_tag))
            else:
                key.append(
                    (
                        str(item["name"]),
                        tuple(str(dep) for dep in item.get("depends_on", ())),
                        str(item.get("generation", "v3")),
                        str(item.get("formula_tag", "custom")),
                    )
                )
        return tuple(key)

    def detect_lineage_cycles(
        self,
        nodes: list[FeatureLineageNode | dict[str, Any]] | None = None,
        raise_on_cycle: bool = False,
    ) -> LineageCheckResult:
        lineage_key = self._lineage_cache_key(nodes)
        cached_check = self._lineage_check_cache.get(lineage_key)
        if cached_check is not None:
            if raise_on_cycle and not cached_check.acyclic:
                raise SchemaCycleError(list(cached_check.cycle_path))
            return cached_check

        coerced = self._coerce_lineage(nodes)
        adj: dict[str, tuple[str, ...]] = {n.name: n.depends_on for n in coerced}
        for n in coerced:
            for dep in n.depends_on:
                if dep not in adj:
                    adj[dep] = ()

        state: dict[str, int] = {}
        stack: list[str] = []
        topo: list[str] = []

        def dfs(node_name: str) -> list[str] | None:
            state[node_name] = 1
            stack.append(node_name)
            for dep in adj.get(node_name, ()):
                dep_state = state.get(dep, 0)
                if dep_state == 1:
                    idx = stack.index(dep)
                    return stack[idx:] + [dep]
                if dep_state == 0:
                    cycle = dfs(dep)
                    if cycle is not None:
                        return cycle
            stack.pop()
            state[node_name] = 2
            topo.append(node_name)
            return None

        for node_name in sorted(adj):
            if state.get(node_name, 0) == 0:
                found_cycle = dfs(node_name)
                if found_cycle is not None:
                    cycle_result = LineageCheckResult(
                        acyclic=False,
                        topological_order=(),
                        cycle_path=tuple(found_cycle),
                        node_count=len(adj),
                    )
                    self._lineage_check_cache[lineage_key] = cycle_result
                    if raise_on_cycle:
                        raise SchemaCycleError(found_cycle)
                    return cycle_result

        ok_result = LineageCheckResult(
            acyclic=True,
            topological_order=tuple(topo),
            cycle_path=(),
            node_count=len(adj),
        )
        self._lineage_check_cache[lineage_key] = ok_result
        return ok_result

    @staticmethod
    def sucrose_solubility_mass_ratio(temp_c: float) -> float:
        """Compute pure sucrose solubility ratio (g sucrose / g water) via Vavrinecz polynomial."""
        t = max(20.0, min(105.0, float(temp_c)))
        pct = (
            64.447
            + 0.08222 * t
            + 0.0016169 * (t ** 2)
            - 1.558e-6 * (t ** 3)
            - 4.63e-8 * (t ** 4)
        )
        pct = max(55.0, min(88.0, pct))
        return pct / (100.0 - pct)

    @classmethod
    def compute_supersat_ratio(cls, brix_bx: float, purity_pct: float, temp_c: float) -> float:
        bx = max(25.0, min(95.0, float(brix_bx)))
        pur = max(35.0, min(100.0, float(purity_pct)))
        massecuite_ratio = bx / max(1.0, 100.0 - bx)
        sol_pure = cls.sucrose_solubility_mass_ratio(temp_c)
        impurity_factor = 1.0 + 0.0022 * max(0.0, 100.0 - pur)
        supersat = massecuite_ratio / (sol_pure * impurity_factor)
        return round(max(0.4, min(2.5, supersat)), 6)

    @staticmethod
    def _v1_to_v2(raw: dict[str, Any], notes: list[str]) -> dict[str, float]:
        if raw.get("brix_pct") is not None:
            brix_pct = float(raw["brix_pct"])
        elif raw.get("brix_raw") is not None:
            brix_pct = float(raw["brix_raw"])
            notes.append("v1:brix_raw->v2:brix_pct")
        elif raw.get("refract_index") is not None:
            nd = float(raw["refract_index"])
            brix_pct = round(max(35.0, min(96.0, REFRACT_BRIX_SLOPE * (nd - REFRACT_WATER_ND20))), 4)
            notes.append("v1:refract_index->v2:brix_pct")
        else:
            brix_pct = 79.0
            notes.append("v1:brix_defaulted")

        if raw.get("purity_pct") is not None:
            purity_pct = float(raw["purity_pct"])
        elif raw.get("sucrose_pol") is not None and brix_pct > 0.0:
            purity_pct = round(min(99.9, max(40.0, (float(raw["sucrose_pol"]) / brix_pct) * 100.0)), 4)
            notes.append("v1:sucrose_pol->v2:purity_pct")
        else:
            purity_pct = 82.0

        if raw.get("vac_kpa") is not None:
            vac_kpa = float(raw["vac_kpa"])
        elif raw.get("pan_vac_mmhg") is not None:
            vac_kpa = round(float(raw["pan_vac_mmhg"]) * MMHG_TO_KPA, 4)
            notes.append("v1:pan_vac_mmhg->v2:vac_kpa")
        else:
            vac_kpa = 84.0

        if raw.get("temp_c") is not None:
            temp_c = float(raw["temp_c"])
        elif raw.get("temp_f") is not None:
            temp_c = round((float(raw["temp_f"]) - 32.0) * (5.0 / 9.0), 4)
            notes.append("v1:temp_f->v2:temp_c")
        else:
            temp_c = 66.5

        if raw.get("cond_ms") is not None:
            cond_ms = float(raw["cond_ms"])
        elif raw.get("cond_us_cm") is not None:
            cond_ms = round(float(raw["cond_us_cm"]) / 1000.0, 5)
            notes.append("v1:cond_us_cm->v2:cond_ms")
        else:
            cond_ms = 2.2

        if raw.get("torque_pct") is not None:
            torque_pct = float(raw["torque_pct"])
        elif raw.get("motor_amps") is not None:
            rated = max(1.0, float(raw.get("rated_amps", 70.0)))
            torque_pct = round(float(raw["motor_amps"]) / rated, 4)
            notes.append("v1:motor_amps->v2:torque_pct")
        else:
            torque_pct = 0.6

        if raw.get("seed_dose_ml") is not None:
            seed_dose = float(raw["seed_dose_ml"])
        elif raw.get("seed_grams") is not None:
            seed_dose = round(float(raw["seed_grams"]) * 1.15, 3)
            notes.append("v1:seed_grams->v2:seed_dose_ml")
        else:
            seed_dose = 520.0

        return {
            "brix_pct": brix_pct,
            "purity_pct": purity_pct,
            "vac_kpa": vac_kpa,
            "temp_c": temp_c,
            "cond_ms": cond_ms,
            "torque_pct": torque_pct,
            "seed_dose_ml": seed_dose,
        }

    def _v2_to_v3(self, v2_data: dict[str, Any], notes: list[str]) -> dict[str, float]:
        brix_bx = float(v2_data.get("massecuite_brix_bx", v2_data.get("brix_pct", 79.0)))
        purity_pct = float(v2_data.get("apparent_purity_pct", v2_data.get("purity_pct", 82.0)))
        vac_kpa = float(v2_data.get("vacuum_kpa", v2_data.get("vac_kpa", 84.0)))
        temp_c = float(v2_data.get("massecuite_temp_c", v2_data.get("temp_c", 66.5)))
        cond_ms = float(v2_data.get("conductivity_ms_cm", v2_data.get("cond_ms", 2.2)))
        seed_ml = float(v2_data.get("seed_slurry_dose_ml", v2_data.get("seed_dose_ml", 520.0)))
        load_ratio = float(v2_data.get("agitator_load_ratio", v2_data.get("torque_pct", 0.6)))

        if v2_data.get("supersat_ratio") is not None:
            supersat = float(v2_data["supersat_ratio"])
        else:
            supersat = self.compute_supersat_ratio(brix_bx, purity_pct, temp_c)
            notes.append("v2->v3:computed_supersat_ratio")

        nucleation_idx = round(
            max(0.0, (supersat - 0.85) * 1.8 + load_ratio * 0.45 - cond_ms * 0.08),
            6,
        )
        return {
            "massecuite_brix_bx": round(brix_bx, 4),
            "apparent_purity_pct": round(purity_pct, 4),
            "vacuum_kpa": round(vac_kpa, 4),
            "massecuite_temp_c": round(temp_c, 4),
            "conductivity_ms_cm": round(cond_ms, 5),
            "supersat_ratio": supersat,
            "seed_slurry_dose_ml": round(seed_ml, 3),
            "agitator_load_ratio": round(load_ratio, 4),
            "crystal_nucleation_index": nucleation_idx,
        }

    def bridge_to_v3(
        self,
        raw_record: dict[str, Any],
        source_generation: str,
        resolved_brix_override: float | None = None,
        purity_override: float | None = None,
        lineage_nodes: list[FeatureLineageNode | dict[str, Any]] | None = None,
        config_hash: str | None = None,
    ) -> BridgedFeatureRecord:
        if source_generation not in SCHEMA_GENERATIONS:
            raise ValueError(f"Unsupported schema_generation '{source_generation}'")
        lineage = self.detect_lineage_cycles(lineage_nodes, raise_on_cycle=True)

        payload_copy = {k: v for k, v in raw_record.items() if not str(k).startswith("_")}
        if resolved_brix_override is not None:
            payload_copy["massecuite_brix_bx"] = float(resolved_brix_override)
            payload_copy["brix_pct"] = float(resolved_brix_override)
        if purity_override is not None and payload_copy.get("apparent_purity_pct") is None and payload_copy.get("purity_pct") is None:
            payload_copy["apparent_purity_pct"] = float(purity_override)
            payload_copy["purity_pct"] = float(purity_override)

        effective_hash = config_hash or self.active_config_hash
        fp_raw = json.dumps(payload_copy, sort_keys=True, separators=(",", ":"), default=str)
        fingerprint = hashlib.sha256(fp_raw.encode("utf-8")).hexdigest()[:24]
        cache_key = (effective_hash, source_generation, fingerprint)

        with self._lock:
            if effective_hash != self._config_hash:
                self._cache.clear()
                self._config_hash = effective_hash
                self._stats.active_config_hash = effective_hash
            cached = self._cache.get(cache_key)
            if cached is not None:
                self._stats.hits += 1
                return BridgedFeatureRecord(
                    source_generation=source_generation,
                    target_generation="v3",
                    config_hash=effective_hash,
                    cache_hit=True,
                    features=dict(cached["features"]),
                    lineage_order=lineage.topological_order,
                    bridging_notes=list(cached["notes"]),
                )

        notes: list[str] = []
        if source_generation == "v1":
            v2_payload = self._v1_to_v2(payload_copy, notes)
            if resolved_brix_override is not None:
                v2_payload["brix_pct"] = float(resolved_brix_override)
                notes.append("refract_override_applied")
            v3_features = self._v2_to_v3(v2_payload, notes)
        elif source_generation == "v2":
            notes.append("v2->v3:normalized")
            v3_features = self._v2_to_v3(payload_copy, notes)
        else:
            notes.append("v3:validated")
            v3_features = self._v2_to_v3(payload_copy, notes)

        with self._lock:
            self._cache[cache_key] = {"features": dict(v3_features), "notes": list(notes)}
            self._stats.misses += 1
            self._stats.cached_entries = len(self._cache)

        return BridgedFeatureRecord(
            source_generation=source_generation,
            target_generation="v3",
            config_hash=effective_hash,
            cache_hit=False,
            features=v3_features,
            lineage_order=lineage.topological_order,
            bridging_notes=notes,
        )
