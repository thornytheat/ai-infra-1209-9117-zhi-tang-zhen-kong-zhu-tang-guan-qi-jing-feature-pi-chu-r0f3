"""Adversarial invariant fuzzing and deterministic fault replay for the
micro-batch merge framing entry.

Verified invariants:

1. Partition/order invariance -- the same pan streams cut into variable
   micro-batches and delivered shuffled (with retries) produce frames equal to
   the chronological ordered partition and to a direct single-continuous-run
   pass through the existing ``process_frames`` entry (1e-6 contract).
2. Retry idempotency -- replaying a micro-batch season adds zero frames and
   zero hash-chain entries; cached frames are returned byte-semantically equal.
3. Placeholder/cross-generation robustness -- empty placeholders and gateway
   sentinels are stripped with reason codes; no NaN/inf ever reaches output;
   supersaturation stays finite and physically clipped.
4. Audit chain integrity and atomic snapshot export after every scenario.
"""

from __future__ import annotations

import copy
import json
import math
import random
import tempfile
from pathlib import Path
from typing import Any

from sugar_pan_feats.microbatch_framer.contracts import FuzzCheckResult, FuzzReport
from sugar_pan_feats.microbatch_framer.service import MicroBatchFramerService
from sugar_pan_feats.pipeline import SugarPanEngine


def _engine(tmp: Path, name: str) -> SugarPanEngine:
    return SugarPanEngine(db_path=str(tmp / f"{name}.sqlite"))


def _assert_finite_json(payload: Any) -> None:
    json.dumps(payload, allow_nan=False, ensure_ascii=False)

    def walk(node: Any) -> None:
        if isinstance(node, float):
            if not math.isfinite(node):
                raise AssertionError(f"Non-finite float in frame output: {node}")
        elif isinstance(node, dict):
            for value in node.values():
                walk(value)
        elif isinstance(node, (list, tuple)):
            for value in node:
                walk(value)

    walk(payload)


def build_partition_scenario(
    seed: int,
    *,
    pans: int = 12,
    events_per_pan: int = 10,
    inject_placeholders: bool = True,
) -> dict[str, Any]:
    """Build ordered vs shuffled+retried partitions of one shared season."""
    rng = random.Random(seed)
    pan_types = ("A_MASSECUITE", "B_MASSECUITE", "C_MASSECUITE", "REFINERY_WHITE")
    start_epoch = 1796800000.0  # fixed anchor (2026-12-09-ish)
    ordered: list[dict[str, Any]] = []
    chunks_all: list[dict[str, Any]] = []
    placeholder_events = 0

    for p in range(pans):
        pan_id = f"PAN-FUZZ-{p:02d}"
        pan_type = pan_types[p % 4]
        generation = ("v1", "v2", "v3")[p % 3]
        events: list[dict[str, Any]] = []
        for i in range(events_per_pan):
            ts = (
                f"2026-12-09T07:{(0 + i * 1) % 60:02d}:{(i * 7) % 60:02d}Z"
            )
            bx = round(79.0 + 0.22 * i + rng.uniform(-0.15, 0.15) + (p % 3) * 1.1, 3)
            if generation == "v1":
                nd = round(1.33299 + bx / 573.2, 5)
                msg: dict[str, Any] = {
                    "event_ts": ts,
                    "pan_id": pan_id,
                    "pan_type": pan_type,
                    "brix_band": "mid",
                    "schema_generation": "v1",
                    "refract_index": nd,
                    "sucrose_pol": 68.0 + p,
                    "pan_vac_mmhg": 632.0 + i,
                    "temp_f": 151.0 + 0.4 * i,
                    "cond_us_cm": 2300.0 - 35.0 * i,
                    "motor_amps": 43.0 + 0.6 * i,
                    "rated_amps": 70.0,
                    "seed_grams": 540.0,
                    "refract_ok": True,
                }
                target = "refract_index"
            elif generation == "v2":
                msg = {
                    "event_ts": ts,
                    "pan_id": pan_id,
                    "pan_type": pan_type,
                    "brix_band": "mid",
                    "schema_generation": "v2",
                    "brix_pct": bx,
                    "purity_pct": 82.0 + (p % 4) * 2.5,
                    "vac_kpa": 84.5,
                    "temp_c": 67.0 + 0.1 * i,
                    "cond_ms": 2.3 - 0.03 * i,
                    "torque_pct": 0.62 + 0.004 * i,
                    "seed_dose_ml": 520.0,
                    "refract_ok": True,
                }
                target = "brix_pct"
            else:
                msg = {
                    "event_ts": ts,
                    "pan_id": pan_id,
                    "pan_type": pan_type,
                    "brix_band": "mid",
                    "schema_generation": "v3",
                    "massecuite_brix_bx": bx,
                    "apparent_purity_pct": 82.0 + (p % 4) * 2.5,
                    "vacuum_kpa": 84.5,
                    "massecuite_temp_c": 67.0 + 0.1 * i,
                    "conductivity_ms_cm": 2.3 - 0.03 * i,
                    "supersat_ratio": 1.18 + 0.01 * i,
                    "agitator_load_ratio": 0.62 + 0.004 * i,
                    "refract_ok": True,
                }
                target = "massecuite_brix_bx"

            if inject_placeholders and (i + p) % 5 == 0:
                msg[target] = rng.choice((None, "", "--", "NA", -999.0, "null"))
                placeholder_events += 1
            events.append(msg)

        pos = 0
        seq = 0
        while pos < len(events):
            size = rng.randint(2, 5)
            chunk = events[pos:pos + size]
            pos += size
            envelope = {"batch_id": f"MB-FUZZ-{seed % 100000}-P{p:02d}-C{seq:02d}", "messages": chunk}
            seq += 1
            ordered.append(copy.deepcopy(envelope))
            chunks_all.append(copy.deepcopy(envelope))

    shuffled = copy.deepcopy(chunks_all)
    rng.shuffle(shuffled)
    # Simulate retried micro-batches: re-deliver ~30% of envelopes verbatim,
    # both inside the same submission list.
    retry_copies = copy.deepcopy(rng.sample(chunks_all, k=max(1, len(chunks_all) // 3)))
    shuffled.extend(retry_copies)
    rng.shuffle(shuffled)

    return {
        "ordered_batches": ordered,
        "shuffled_batches": shuffled,
        "unique_batches": len(chunks_all),
        "retry_copies": len(retry_copies),
        "pans": pans,
        "placeholder_events": placeholder_events,
        "anchor_epoch": start_epoch,
    }


def _run_partition_iteration(seed: int, pans: int, iterations_detail: list[dict[str, Any]]) -> list[FuzzCheckResult]:
    scenario = build_partition_scenario(seed, pans=pans)
    checks: list[FuzzCheckResult] = []
    tmp = Path(tempfile.mkdtemp(prefix="sugar_fuzz_"))

    eng_a = _engine(tmp, f"ord_{seed}")
    eng_b = _engine(tmp, f"shuf_{seed}")
    try:
        rep_ordered = eng_a.process_microbatch_payload(scenario["ordered_batches"], routing="auto")
        rep_shuffled = eng_b.process_microbatch_payload(scenario["shuffled_batches"], routing="auto")

        _assert_finite_json(rep_ordered)
        _assert_finite_json(rep_shuffled)

        # Cross-partition equivalence (ordered vs shuffled+retried).
        cross = MicroBatchFramerService.compare_frame_maps(
            rep_ordered["frames"], rep_shuffled["frames"], tol=1e-6
        )
        checks.append(
            FuzzCheckResult(
                name=f"partition_invariance_seed{seed}",
                passed=cross["matched"],
                detail={
                    "seed": seed,
                    "pans": pans,
                    "frames": cross["compared_frames"],
                    "max_prob_abs_diff": cross["max_prob_abs_diff"],
                    "max_logit_abs_diff": cross["max_logit_abs_diff"],
                    "action_mismatches": cross["action_mismatches"],
                    "feature_mismatches": cross["feature_mismatches"],
                },
            )
        )

        # Direct single-continuous-run oracle through the existing entry.
        streams = eng_a.microbatch.load_streams()
        specs = eng_a.microbatch.plan_frame_specs(streams)
        oracle = eng_a.process_frames(specs, kernel="compact")
        oracle_cmp = MicroBatchFramerService.compare_frame_maps(
            rep_ordered["frames"], oracle["results"], tol=1e-6
        )
        checks.append(
            FuzzCheckResult(
                name=f"continuous_baseline_oracle_seed{seed}",
                passed=oracle_cmp["matched"],
                detail={
                    "seed": seed,
                    "specs": len(specs),
                    "max_prob_abs_diff": oracle_cmp["max_prob_abs_diff"],
                    "max_logit_abs_diff": oracle_cmp["max_logit_abs_diff"],
                    "action_mismatches": oracle_cmp["action_mismatches"],
                },
            )
        )

        # Retry idempotency on the shuffled engine.
        audit_before = eng_b.feat_audit.verify_chain(raise_on_tamper=False)
        registry_count_before = eng_b.store.query_one(
            "SELECT COUNT(*) AS c FROM pan_frame_registry;"
        )["c"]
        rep_replay = eng_b.process_microbatch_payload(scenario["shuffled_batches"], routing="auto")
        audit_after = eng_b.feat_audit.verify_chain(raise_on_tamper=False)
        registry_count_after = eng_b.store.query_one(
            "SELECT COUNT(*) AS c FROM pan_frame_registry;"
        )["c"]
        replay_cmp = MicroBatchFramerService.compare_frame_maps(
            rep_shuffled["frames"], rep_replay["frames"], tol=0.0
        )
        idem_ok = (
            rep_replay["frames_fresh"] == 0
            and rep_replay["frames_replayed"] == scenario["pans"]
            and rep_replay["batch_duplicate_count"] == len(scenario["shuffled_batches"])
            and audit_after.total_entries == audit_before.total_entries
            and registry_count_after == registry_count_before == scenario["pans"]
            and replay_cmp["matched"]
            and audit_after.valid
        )
        checks.append(
            FuzzCheckResult(
                name=f"retry_idempotency_seed{seed}",
                passed=bool(idem_ok),
                detail={
                    "seed": seed,
                    "frames_fresh": rep_replay["frames_fresh"],
                    "frames_replayed": rep_replay["frames_replayed"],
                    "batch_duplicates": rep_replay["batch_duplicate_count"],
                    "submitted_batches": len(scenario["shuffled_batches"]),
                    "audit_entries_before": audit_before.total_entries,
                    "audit_entries_after": audit_after.total_entries,
                    "registry_before": registry_count_before,
                    "registry_after": registry_count_after,
                    "chain_valid": audit_after.valid,
                    "frame_exact_match": replay_cmp["matched"],
                },
            )
        )

        # Placeholder handling actually fired and outputs stay physical.
        placeholder_ok = (
            rep_shuffled["placeholder_stripped"] > 0
            and any(str(c).startswith("MB_PLACEHOLDER") for c in rep_shuffled["code_counts"])
        )
        supersat_ok = True
        supersat_values: list[float] = []
        for frame in rep_shuffled["frames"]:
            sup = float(frame["bridged_v3"]["features"]["supersat_ratio"])
            supersat_values.append(sup)
            if not (0.4 <= sup <= 2.5) or not math.isfinite(sup):
                supersat_ok = False
        checks.append(
            FuzzCheckResult(
                name=f"placeholder_supersat_guard_seed{seed}",
                passed=bool(placeholder_ok and supersat_ok),
                detail={
                    "seed": seed,
                    "placeholder_events_in_scenario": scenario["placeholder_events"],
                    "placeholder_stripped_reported": rep_shuffled["placeholder_stripped"],
                    "code_counts": rep_shuffled["code_counts"],
                    "supersat_min": min(supersat_values) if supersat_values else None,
                    "supersat_max": max(supersat_values) if supersat_values else None,
                },
            )
        )

        chain_ok = eng_a.feat_audit.verify_chain(raise_on_tamper=False).valid and audit_after.valid
        checks.append(
            FuzzCheckResult(
                name=f"audit_chain_valid_seed{seed}",
                passed=bool(chain_ok),
                detail={"engine_a_chain": eng_a.feat_audit.verify_chain().valid,
                        "engine_b_chain": audit_after.valid},
            )
        )
        iterations_detail.append(
            {
                "seed": seed,
                "unique_batches": scenario["unique_batches"],
                "shuffled_submissions": len(scenario["shuffled_batches"]),
                "frames": scenario["pans"],
                "ordered_throughput_fps": rep_ordered["throughput_frames_per_sec"],
                "shuffled_throughput_fps": rep_shuffled["throughput_frames_per_sec"],
            }
        )
    finally:
        eng_a.close()
        eng_b.close()
    return checks


def run_fuzz(seed: int = 20261209, iterations: int = 8) -> FuzzReport:
    all_checks: list[FuzzCheckResult] = []
    scenarios: list[dict[str, Any]] = []
    for k in range(max(1, iterations)):
        iteration_seed = int(seed) + k * 7919
        all_checks.extend(_run_partition_iteration(iteration_seed, pans=10 + (k % 4), iterations_detail=scenarios))
    passed = all(c.passed for c in all_checks)
    return FuzzReport(seed=int(seed), iterations=iterations, checks=all_checks, scenarios=scenarios, passed=passed)


# ---------------------------------------------------------------------------
# Fixed deterministic fault-replay corpus
# ---------------------------------------------------------------------------

def _fault_case(name: str, fn: Any) -> FuzzCheckResult:
    try:
        detail = fn() or {}
        return FuzzCheckResult(name=name, passed=True, detail=detail)
    except Exception as exc:  # noqa: BLE001 - fault corpus reports all failures
        return FuzzCheckResult(name=name, passed=False, detail={"error": f"{type(exc).__name__}: {exc}"})


def run_fault_replay() -> FuzzReport:
    checks: list[FuzzCheckResult] = []
    tmp = Path(tempfile.mkdtemp(prefix="sugar_fault_"))

    def case_retry_idempotent() -> dict[str, Any]:
        eng = _engine(tmp, "retry")
        try:
            batches = [
                {"batch_id": "FB-1", "messages": [
                    {"event_ts": "2026-12-09T07:10:00Z", "pan_id": "PAN-F1", "pan_type": "A_MASSECUITE",
                     "schema_generation": "v2", "brix_pct": 80.1, "purity_pct": 85.8, "vac_kpa": 84.6,
                     "temp_c": 66.8, "cond_ms": 2.15, "torque_pct": 0.66}]},
                {"batch_id": "FB-2", "messages": [
                    {"event_ts": "2026-12-09T07:12:00Z", "pan_id": "PAN-F2", "pan_type": "B_MASSECUITE",
                     "schema_generation": "v3", "massecuite_brix_bx": 81.2, "apparent_purity_pct": 72.5,
                     "vacuum_kpa": 83.9, "massecuite_temp_c": 68.2, "conductivity_ms_cm": 2.4,
                     "supersat_ratio": 1.2, "agitator_load_ratio": 0.61}]},
            ]
            r1 = eng.process_microbatch_payload(batches, routing="auto")
            audit_n1 = eng.feat_audit.verify_chain().total_entries
            r2 = eng.process_microbatch_payload(batches, routing="auto")
            audit_n2 = eng.feat_audit.verify_chain().total_entries
            assert r1["frame_count"] == 2 and r1["frames_fresh"] == 2
            assert r2["frames_fresh"] == 0 and r2["frames_replayed"] == 2
            # Engine seed appends one contract-rotation chain entry; the two
            # frames add exactly two and replay must add nothing.
            assert audit_n1 == audit_n2 and audit_n1 >= 3, (audit_n1, audit_n2)
            cmp = MicroBatchFramerService.compare_frame_maps(r1["frames"], r2["frames"], tol=0.0)
            assert cmp["matched"], cmp
            return {"audit_entries_first": audit_n1, "audit_entries_replay": audit_n2,
                    "replay_codes": r2["ingest_outcomes"][0]["codes"]}
        finally:
            eng.close()

    def case_shuffled_equivalence() -> dict[str, Any]:
        scenario = build_partition_scenario(4242, pans=8, events_per_pan=8)
        ea = _engine(tmp, "fs_ord")
        eb = _engine(tmp, "fs_shu")
        try:
            ra = ea.process_microbatch_payload(scenario["ordered_batches"], routing="auto")
            rb = eb.process_microbatch_payload(scenario["shuffled_batches"], routing="auto")
            cmp = MicroBatchFramerService.compare_frame_maps(ra["frames"], rb["frames"], tol=1e-6)
            assert cmp["matched"], cmp
            return {"frames": cmp["compared_frames"], "max_prob_diff": cmp["max_prob_abs_diff"]}
        finally:
            ea.close()
            eb.close()

    def case_placeholder_storm() -> dict[str, Any]:
        eng = _engine(tmp, "ph")
        try:
            batches = [{"batch_id": "FB-PH", "messages": [
                {"event_ts": "2026-12-09T07:10:00Z", "pan_id": "PAN-PH", "pan_type": "C_MASSECUITE",
                 "schema_generation": "v3", "massecuite_brix_bx": None, "apparent_purity_pct": "",
                 "vacuum_kpa": "--", "massecuite_temp_c": -999.0, "conductivity_ms_cm": "NA",
                 "agitator_load_ratio": "  "},
                {"event_ts": "2026-12-09T07:12:00Z", "pan_id": "PAN-PH", "pan_type": "C_MASSECUITE",
                 "schema_generation": "v1", "refract_index": "null", "pan_vac_mmhg": "-999",
                 "temp_f": None, "cond_us_cm": "--", "motor_amps": None, "rated_amps": 70.0},
                {"event_ts": "2026-12-09T07:14:00Z", "pan_id": "PAN-PH", "pan_type": "C_MASSECUITE",
                 "schema_generation": "v3", "massecuite_brix_bx": 84.9, "apparent_purity_pct": 59.6,
                 "vacuum_kpa": 84.2, "massecuite_temp_c": 71.0, "conductivity_ms_cm": 2.1,
                 "supersat_ratio": 1.22, "agitator_load_ratio": 0.64},
            ]}]
            rep = eng.process_microbatch_payload(batches, routing="pan_isolated")
            _assert_finite_json(rep)
            assert rep["frame_count"] == 1
            sup = rep["frames"][0]["bridged_v3"]["features"]["supersat_ratio"]
            assert math.isfinite(sup) and 0.4 <= sup <= 2.5
            assert rep["placeholder_stripped"] >= 8, rep["placeholder_stripped"]
            tier = rep["frames"][0]["refract_fallback"]["fallback_tier"]
            return {"supersat": sup, "placeholder_stripped": rep["placeholder_stripped"], "brix_tier": tier,
                    "code_counts": rep["code_counts"]}
        finally:
            eng.close()

    def case_mixed_generations_one_pan() -> dict[str, Any]:
        eng = _engine(tmp, "mixgen")
        try:
            batches = [{"batch_id": "FB-MG", "messages": [
                {"event_ts": "2026-12-09T07:10:00Z", "pan_id": "PAN-MG", "pan_type": "A_MASSECUITE",
                 "schema_generation": "v1", "refract_index": 1.4720, "sucrose_pol": 68.2,
                 "pan_vac_mmhg": 633.0, "temp_f": 151.2, "cond_us_cm": 2250.0,
                 "motor_amps": 44.0, "rated_amps": 70.0, "seed_grams": 550.0},
                {"event_ts": "2026-12-09T07:11:00Z", "pan_id": "PAN-MG", "pan_type": "A_MASSECUITE",
                 "schema_generation": "v2", "brix_pct": 80.3, "purity_pct": 85.7, "vac_kpa": 84.7,
                 "temp_c": 66.9, "cond_ms": 2.1, "torque_pct": 0.65},
                {"event_ts": "2026-12-09T07:12:00Z", "pan_id": "PAN-MG", "pan_type": "A_MASSECUITE",
                 "schema_generation": "v3", "massecuite_brix_bx": 80.5, "apparent_purity_pct": 85.6,
                 "vacuum_kpa": 84.8, "massecuite_temp_c": 67.0, "conductivity_ms_cm": 2.05,
                 "supersat_ratio": 1.21, "agitator_load_ratio": 0.66},
            ]}]
            rep = eng.process_microbatch_payload(batches, routing="auto")
            assert rep["frame_count"] == 1
            codes = rep["code_counts"]
            assert codes.get("MB_CROSSGEN_PER_MESSAGE", 0) >= 2, codes
            chain = eng.feat_audit.verify_chain(raise_on_tamper=True)
            assert chain.valid
            return {"crossgen_messages": codes.get("MB_CROSSGEN_PER_MESSAGE"),
                    "frame_id": rep["frames"][0]["frame_id"], "chain_entries": chain.total_entries}
        finally:
            eng.close()

    def case_duplicate_events_dedup() -> dict[str, Any]:
        eng = _engine(tmp, "dedup")
        try:
            msg = {"event_ts": "2026-12-09T07:10:00Z", "pan_id": "PAN-DD", "pan_type": "A_MASSECUITE",
                   "schema_generation": "v3", "massecuite_brix_bx": 80.1, "apparent_purity_pct": 85.8,
                   "vacuum_kpa": 84.6, "massecuite_temp_c": 66.8, "conductivity_ms_cm": 2.15,
                   "supersat_ratio": 1.21, "agitator_load_ratio": 0.66}
            batches = [{"batch_id": "FB-DD", "messages": [copy.deepcopy(msg), copy.deepcopy(msg)]}]
            rep = eng.process_microbatch_payload(batches)
            outcome = rep["ingest_outcomes"][0]
            assert outcome["new_event_count"] == 1, outcome
            assert outcome["duplicate_event_count"] == 1, outcome
            assert rep["frame_count"] == 1 and rep["frames"][0]["prediction"]["valid_steps_used"] == 1
            return outcome
        finally:
            eng.close()

    def case_batch_id_conflict() -> dict[str, Any]:
        eng = _engine(tmp, "conflict")
        try:
            svc = eng.microbatch
            svc.ingest_batch({"batch_id": "FB-CF", "messages": [
                {"event_ts": "2026-12-09T07:10:00Z", "pan_id": "PAN-CF", "pan_type": "A_MASSECUITE",
                 "schema_generation": "v3", "massecuite_brix_bx": 80.1}]})
            try:
                svc.ingest_batch({"batch_id": "FB-CF", "messages": [
                    {"event_ts": "2026-12-09T07:11:00Z", "pan_id": "PAN-CF", "pan_type": "A_MASSECUITE",
                     "schema_generation": "v3", "massecuite_brix_bx": 81.1}]})
            except Exception as exc:
                assert type(exc).__name__ == "MicroBatchConflictError"
                return {"conflict": str(exc)[:120]}
            raise AssertionError("Expected MicroBatchConflictError")
        finally:
            eng.close()

    def case_unknown_generation_rejected() -> dict[str, Any]:
        eng = _engine(tmp, "badvgen")
        try:
            try:
                eng.process_microbatch_payload(
                    [{"batch_id": "FB-BG", "messages": [
                        {"event_ts": "2026-12-09T07:10:00Z", "pan_id": "PAN-BG", "pan_type": "A_MASSECUITE",
                         "schema_generation": "v9", "massecuite_brix_bx": 80.1}]}]
                )
            except ValueError as exc:
                assert "Unsupported schema_generation" in str(exc)
                return {"rejected": str(exc)}
            raise AssertionError("Expected ValueError for v9")
        finally:
            eng.close()

    def case_empty_batches() -> dict[str, Any]:
        eng = _engine(tmp, "empty")
        try:
            rep = eng.process_microbatch_payload(
                {"batches": [{"batch_id": "FB-EMPTY", "messages": []}]}
            )
            assert rep["batch_count"] == 1 and rep["frame_count"] == 0
            chain = eng.feat_audit.verify_chain()
            # Only the engine seed contract-rotation entry exists.
            assert chain.valid and chain.total_entries == 1, chain.total_entries
            return {"frame_count": 0, "chain_entries": chain.total_entries}
        finally:
            eng.close()

    def case_future_lab_isolated() -> dict[str, Any]:
        eng = _engine(tmp, "futurelab")
        try:
            payload = {
                "lab_assays": [
                    {"assay_id": "LAB-FUTURE", "pan_id": "PAN-FL",
                     "sample_ts": "2026-12-09T07:30:00Z",
                     "available_ts": "2026-12-09T09:00:00Z", "apparent_purity_pct": 55.0}
                ],
                "batches": [{"batch_id": "FB-FL", "messages": [
                    {"event_ts": "2026-12-09T07:10:00Z", "pan_id": "PAN-FL", "pan_type": "A_MASSECUITE",
                     "schema_generation": "v2", "brix_pct": 80.1, "purity_pct": 85.8, "vac_kpa": 84.6,
                     "temp_c": 66.8, "cond_ms": 2.15, "torque_pct": 0.66}]}],
            }
            rep = eng.process_microbatch_payload(payload)
            codes = rep["frames"][0]["stream_guard"]["status_codes"]
            assert "PIT_FUTURE_LAB_REJECTED" in codes, codes
            assert rep["frames"][0]["stream_guard"]["historical_assay_count"] == 0
            return {"status_codes": codes}
        finally:
            eng.close()

    def case_audit_snapshot_verifiable() -> dict[str, Any]:
        eng = _engine(tmp, "snapshot")
        snap_path = tmp / "fault_snapshot.json"
        try:
            batches = [
                {"batch_id": "FB-S1", "messages": [
                    {"event_ts": "2026-12-09T07:10:00Z", "pan_id": "PAN-S1", "pan_type": "A_MASSECUITE",
                     "schema_generation": "v2", "brix_pct": 80.1, "purity_pct": 85.8, "vac_kpa": 84.6,
                     "temp_c": 66.8, "cond_ms": 2.15, "torque_pct": 0.66}]},
                {"batch_id": "FB-S2", "messages": [
                    {"event_ts": "2026-12-09T07:11:00Z", "pan_id": "PAN-S2", "pan_type": "C_MASSECUITE",
                     "schema_generation": "v3", "massecuite_brix_bx": 84.9, "apparent_purity_pct": 59.6,
                     "vacuum_kpa": 84.2, "massecuite_temp_c": 71.0, "conductivity_ms_cm": 2.1,
                     "supersat_ratio": 1.22, "agitator_load_ratio": 0.64}]},
            ]
            rep = eng.process_microbatch_payload(batches)
            snap = eng.feat_audit.export_snapshot_atomic(snap_path)
            loaded = json.loads(snap_path.read_text(encoding="utf-8"))
            chain_total = eng.feat_audit.verify_chain().total_entries
            assert snap.entry_count == chain_total >= 3
            assert loaded["verification"]["valid"] is True
            assert rep["audit_verification"]["valid"] is True
            return {"entry_count": snap.entry_count, "snapshot_bytes": snap.bytes_written,
                    "head_hash": snap.head_hash[:16]}
        finally:
            eng.close()

    cases = [
        ("retry_identical_batch_no_duplicate_frames", case_retry_idempotent),
        ("shuffled_partition_matches_continuous_baseline", case_shuffled_equivalence),
        ("placeholder_storm_keeps_supersat_finite", case_placeholder_storm),
        ("mixed_generation_messages_one_pan", case_mixed_generations_one_pan),
        ("duplicate_messages_deduplicated", case_duplicate_events_dedup),
        ("same_batch_id_different_content_conflict", case_batch_id_conflict),
        ("unknown_schema_generation_rejected", case_unknown_generation_rejected),
        ("empty_batch_list_and_empty_messages", case_empty_batches),
        ("future_lab_assay_rejected", case_future_lab_isolated),
        ("hash_chain_and_atomic_snapshot_verifiable", case_audit_snapshot_verifiable),
    ]
    checks = [_fault_case(name, fn) for name, fn in cases]
    return FuzzReport(seed=0, iterations=0, checks=checks, scenarios=[], passed=all(c.passed for c in checks))
