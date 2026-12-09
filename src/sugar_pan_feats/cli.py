from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from pathlib import Path
from typing import Any

from sugar_pan_feats.pipeline import SugarPanEngine, _project_root
from sugar_pan_feats.server import serve_http
from sugar_pan_feats.sugar_contract_vault.contracts import OptimisticLockConflictError


def _emit_json(payload: dict[str, Any], exit_code: int = 0) -> int:
    print(json.dumps(payload, indent=2, ensure_ascii=False))
    return exit_code


def _atomic_write_json(path: str | Path, payload: dict[str, Any]) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    encoded = json.dumps(payload, indent=2, ensure_ascii=False).encode("utf-8")
    fd, tmp_name = tempfile.mkstemp(prefix=".microbatch_run_", suffix=".tmp", dir=str(target.parent))
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_name, target)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="sugar_pan_feats",
        description="Vacuum pan seeding feature compatibility & supersaturation fallback CLI",
    )
    parser.add_argument("--db-path", help="Optional SQLite WAL database path")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="Run clean multi-generation seeding feature stream")
    sub.add_parser("degraded", help="Run dirty stream with future lab leak, refractometer outage, and OOD input")
    sub.add_parser("drift", help="Run offline PSI/KS drift and imbalanced slice probe")

    run_p = sub.add_parser("run", help="Frame variable-length cross-generation micro-batches (idempotent)")
    run_p.add_argument(
        "--input",
        default="microbatch_season.json",
        help="Micro-batch JSON file (sample_data name or absolute/relative path)",
    )
    run_p.add_argument("--routing", choices=("auto", "mixed", "pan_isolated"), default="auto")
    run_p.add_argument("--kernel", choices=("compact", "dense"), default="compact")
    run_p.add_argument("--window-seconds", type=int, default=None)
    run_p.add_argument("--cadence-seconds", type=int, default=None,
                       help="Optional checkpoint cadence for multi-frame windowed planning")
    run_p.add_argument("--output", help="Atomically write the full verifiable frame report JSON")

    bench_p = sub.add_parser("bench", help="Benchmark mixed-batch vs pan-isolated throughput and peak memory")
    bench_p.add_argument("--pans", type=int, default=5000, help="Canonical pan frames (workload scale)")
    bench_p.add_argument("--events-per-pan", type=int, default=5, help="Mean telemetry steps per frame")
    bench_p.add_argument("--seed", type=int, default=20261209)
    bench_p.add_argument("--repeats", type=int, default=6)
    bench_p.add_argument("--strict", action=argparse.BooleanOptionalAction, default=True,
                         help="Exit 2 when the +20%% throughput / -10%% memory gates are missed")
    bench_p.add_argument("--output", help="Write benchmark report JSON to this path")

    fuzz_p = sub.add_parser("fuzz", help="Randomized out-of-order split / retry / placeholder invariant fuzz")
    fuzz_p.add_argument("--seed", type=int, default=20261209)
    fuzz_p.add_argument("--iterations", type=int, default=8)
    fuzz_p.add_argument("--output", help="Write fuzz report JSON to this path")

    sub.add_parser("fault-replay", help="Replay the fixed adversarial fault corpus and verify every invariant")

    pub_p = sub.add_parser("contract-publish", help="Publish new contract edition with optimistic lock")
    pub_p.add_argument("--expected-version", type=int, required=True)
    pub_p.add_argument("--temperature", type=float, default=1.45)
    pub_p.add_argument("--reason", default="cli_contract_upgrade")

    rb_p = sub.add_parser("contract-rollback", help="Rollback contract to a historical version")
    rb_p.add_argument("--expected-version", type=int, required=True)
    rb_p.add_argument("--target-version", type=int, required=True)
    rb_p.add_argument("--reason", default="cli_contract_rollback")

    sub.add_parser("audit-verify", help="Verify SHA-256 provenance hash chain")

    exp_p = sub.add_parser("audit-export", help="Atomically export provenance audit snapshot JSON")
    exp_p.add_argument("--output", required=True, help="Output JSON snapshot path")

    srv_p = sub.add_parser("serve", help="Start HTTP JSON server")
    srv_p.add_argument("--host", default="0.0.0.0")
    srv_p.add_argument("--port", type=int, default=8000)

    return parser


def _resolve_input_path(input_name: str) -> Path:
    path = Path(input_name)
    if path.is_absolute() or path.exists():
        return path
    sample_path = _project_root() / "sample_data" / input_name
    if sample_path.exists():
        return sample_path
    return path


def _run_microbatch_cli(args: argparse.Namespace) -> int:
    engine = SugarPanEngine(db_path=args.db_path)
    try:
        input_path = _resolve_input_path(args.input)
        payload = engine._load_json(input_path)
        report = engine.process_microbatch_payload(
            payload,
            routing=args.routing,
            kernel=args.kernel,
            window_seconds=args.window_seconds,
            checkpoint_cadence_seconds=args.cadence_seconds,
        )
        if args.output:
            _atomic_write_json(args.output, report)
        return _emit_json(report)
    finally:
        engine.close()


def _run_bench_cli(args: argparse.Namespace) -> int:
    from sugar_pan_feats.microbatch_framer.bench import run_benchmark

    report = run_benchmark(
        pans=args.pans,
        events_per_pan=args.events_per_pan,
        seed=args.seed,
        repeats=args.repeats,
    )
    payload = report.to_dict()
    if args.output:
        _atomic_write_json(args.output, payload)
    _emit_json(payload)
    if args.strict and not report.passed:
        return 2
    return 0


def _run_fuzz_cli(args: argparse.Namespace) -> int:
    from sugar_pan_feats.microbatch_framer.fuzz import run_fuzz

    report = run_fuzz(seed=args.seed, iterations=args.iterations)
    payload = report.to_dict()
    if args.output:
        _atomic_write_json(args.output, payload)
    return _emit_json(payload, exit_code=0 if report.passed else 2)


def _run_fault_replay_cli(args: argparse.Namespace) -> int:
    from sugar_pan_feats.microbatch_framer.fuzz import run_fault_replay

    report = run_fault_replay()
    return _emit_json(report.to_dict(), exit_code=0 if report.passed else 2)


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "serve":
        serve_http(host=args.host, port=args.port, db_path=args.db_path)
        return 0

    if args.command == "run":
        return _run_microbatch_cli(args)
    if args.command == "bench":
        return _run_bench_cli(args)
    if args.command == "fuzz":
        return _run_fuzz_cli(args)
    if args.command == "fault-replay":
        return _run_fault_replay_cli(args)

    engine = SugarPanEngine(db_path=args.db_path)
    try:
        if args.command == "demo":
            return _emit_json(engine.run_sample_file("massecuite_feature_stream.json"))
        if args.command == "degraded":
            return _emit_json(engine.run_sample_file("refract_outage_dirty.json"))
        if args.command == "drift":
            return _emit_json(engine.run_sample_file("crystal_drift_bench.json"))
        if args.command == "contract-publish":
            try:
                res = engine.publish_contract(
                    expected_version=args.expected_version,
                    policy_updates={"calibration_temperature": args.temperature},
                    reason=args.reason,
                )
                return _emit_json(res)
            except OptimisticLockConflictError as exc:
                return _emit_json(
                    {
                        "error": exc.error_code,
                        "detail": str(exc),
                        "expected_version": exc.expected_version,
                        "actual_version": exc.actual_version,
                    },
                    exit_code=2,
                )
        if args.command == "contract-rollback":
            try:
                res = engine.rollback_contract(
                    expected_version=args.expected_version,
                    target_version=args.target_version,
                    reason=args.reason,
                )
                return _emit_json(res)
            except OptimisticLockConflictError as exc:
                return _emit_json(
                    {
                        "error": exc.error_code,
                        "detail": str(exc),
                        "expected_version": exc.expected_version,
                        "actual_version": exc.actual_version,
                    },
                    exit_code=2,
                )
        if args.command == "audit-verify":
            verification = engine.feat_audit.verify_chain(raise_on_tamper=False)
            return _emit_json(verification.to_dict(), exit_code=0 if verification.valid else 2)
        if args.command == "audit-export":
            snap = engine.feat_audit.export_snapshot_atomic(Path(args.output))
            return _emit_json(
                {
                    "output_path": snap.output_path,
                    "entry_count": snap.entry_count,
                    "head_hash": snap.head_hash,
                    "chain_valid": snap.chain_valid,
                    "bytes_written": snap.bytes_written,
                    "exported_at": snap.exported_at,
                }
            )
    finally:
        engine.close()

    return 1


if __name__ == "__main__":
    sys.exit(main())
