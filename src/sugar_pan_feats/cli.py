from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

from sugar_pan_feats.pipeline import SugarPanEngine
from sugar_pan_feats.server import serve_http
from sugar_pan_feats.sugar_contract_vault.contracts import OptimisticLockConflictError


def _emit_json(payload: dict[str, Any], exit_code: int = 0) -> int:
    print(json.dumps(payload, indent=2, ensure_ascii=False))
    return exit_code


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


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "serve":
        serve_http(host=args.host, port=args.port, db_path=args.db_path)
        return 0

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
