from __future__ import annotations

import argparse
import json
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from sugar_pan_feats.brix_schema_bridge.contracts import SchemaCycleError
from sugar_pan_feats.microbatch_framer.contracts import MicroBatchConflictError
from sugar_pan_feats.pipeline import SugarPanEngine
from sugar_pan_feats.sugar_contract_vault.contracts import OptimisticLockConflictError

ROUTE_CATALOG: list[dict[str, str]] = [
    {"method": "GET", "path": "/healthz", "summary": "Liveness, active contract version, and storage health"},
    {"method": "GET", "path": "/routes", "summary": "List available JSON API endpoints"},
    {"method": "GET", "path": "/api/contracts/active", "summary": "Fetch active seeding policy contract & config_hash"},
    {"method": "GET", "path": "/api/contracts/history", "summary": "List contract version transition history"},
    {"method": "POST", "path": "/api/contracts/publish", "summary": "Publish contract upgrade with expected_version lock"},
    {"method": "POST", "path": "/api/contracts/rollback", "summary": "Rollback contract to historical version"},
    {"method": "POST", "path": "/api/frames/process", "summary": "Process single/batch vacuum pan frames end-to-end"},
    {"method": "POST", "path": "/api/microbatches/ingest", "summary": "Idempotent variable-length cross-generation micro-batch merge framing"},
    {"method": "POST", "path": "/api/schema/check-dag", "summary": "Check feature lineage DAG for dependency cycles"},
    {"method": "POST", "path": "/api/drift/evaluate", "summary": "Run offline PSI/KS drift and slice evaluation"},
    {"method": "GET", "path": "/api/audit/verify", "summary": "Verify SHA-256 provenance hash chain integrity"},
    {"method": "POST", "path": "/api/audit/export", "summary": "Atomically export provenance snapshot JSON"},
]


class SugarPanHTTPServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, server_address: tuple[str, int], engine: SugarPanEngine) -> None:
        self.engine = engine
        super().__init__(server_address, SugarPanRequestHandler)


class SugarPanRequestHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: Any) -> None:
        return

    def _send_json(self, status: int, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json_body(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0") or "0")
        if length <= 0:
            return {}
        raw = self.rfile.read(length)
        data = json.loads(raw.decode("utf-8"))
        if not isinstance(data, dict):
            raise ValueError("JSON request body must be an object")
        return data

    def do_GET(self) -> None:
        path = urlparse(self.path).path
        engine: SugarPanEngine = self.server.engine  # type: ignore[attr-defined]
        try:
            if path == "/healthz":
                self._send_json(HTTPStatus.OK, engine.health_summary())
                return
            if path == "/routes":
                self._send_json(HTTPStatus.OK, {"routes": ROUTE_CATALOG})
                return
            if path == "/api/contracts/active":
                self._send_json(HTTPStatus.OK, engine.active_contract())
                return
            if path == "/api/contracts/history":
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "contract_key": engine.contract_key,
                        "history": engine.contract_vault.list_history(engine.contract_key),
                        "invalidations": engine.contract_vault.list_invalidation_events(engine.contract_key),
                    },
                )
                return
            if path == "/api/audit/verify":
                verification = engine.feat_audit.verify_chain(raise_on_tamper=False)
                self._send_json(HTTPStatus.OK, verification.to_dict())
                return
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "NOT_FOUND", "path": path})
        except Exception as exc:
            self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": "INTERNAL_ERROR", "detail": str(exc)})

    def do_POST(self) -> None:
        path = urlparse(self.path).path
        engine: SugarPanEngine = self.server.engine  # type: ignore[attr-defined]
        try:
            body = self._read_json_body()
        except (ValueError, json.JSONDecodeError) as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "INVALID_JSON", "detail": str(exc)})
            return

        try:
            if path == "/api/frames/process":
                frames = body.get("frames")
                if not isinstance(frames, list):
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "MISSING_FRAMES", "detail": "'frames' must be a list"})
                    return
                pad_to = body.get("pad_to")
                res = engine.process_frames(frames, pad_to=int(pad_to) if pad_to is not None else None)
                self._send_json(HTTPStatus.OK, res)
                return

            if path == "/api/contracts/publish":
                if "expected_version" not in body:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "MISSING_EXPECTED_VERSION"})
                    return
                res = engine.publish_contract(
                    expected_version=int(body["expected_version"]),
                    policy_updates=dict(body.get("policy_updates", {})),
                    actor=str(body.get("actor", "api_operator")),
                    reason=str(body.get("reason", "api_publish")),
                )
                self._send_json(HTTPStatus.OK, res)
                return

            if path == "/api/contracts/rollback":
                if "expected_version" not in body or "target_version" not in body:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "MISSING_VERSION_PARAMS"})
                    return
                res = engine.rollback_contract(
                    expected_version=int(body["expected_version"]),
                    target_version=int(body["target_version"]),
                    actor=str(body.get("actor", "api_operator")),
                    reason=str(body.get("reason", "api_rollback")),
                )
                self._send_json(HTTPStatus.OK, res)
                return

            if path == "/api/microbatches/ingest":
                payload = body.get("payload", body)
                res = engine.process_microbatch_payload(
                    payload,
                    routing=str(body.get("routing", "auto")),
                    kernel=str(body.get("kernel", "compact")),
                    bulk_audit=bool(body.get("bulk_audit", True)),
                    window_seconds=(
                        int(body["window_seconds"])
                        if body.get("window_seconds") is not None
                        else None
                    ),
                    checkpoint_cadence_seconds=(
                        int(body["checkpoint_cadence_seconds"])
                        if body.get("checkpoint_cadence_seconds") is not None
                        else None
                    ),
                )
                self._send_json(HTTPStatus.OK, res)
                return

            if path == "/api/schema/check-dag":
                nodes = body.get("nodes")
                check = engine.schema_bridge.detect_lineage_cycles(nodes, raise_on_cycle=False)
                status_code = HTTPStatus.OK if check.acyclic else HTTPStatus.UNPROCESSABLE_ENTITY
                self._send_json(
                    status_code,
                    {
                        "acyclic": check.acyclic,
                        "topological_order": list(check.topological_order),
                        "cycle_path": list(check.cycle_path),
                        "node_count": check.node_count,
                    },
                )
                return

            if path == "/api/drift/evaluate":
                res = engine.evaluate_drift(body)
                self._send_json(HTTPStatus.OK, res)
                return

            if path == "/api/audit/export":
                out_path = body.get("output_path")
                if not out_path:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "MISSING_OUTPUT_PATH"})
                    return
                snap = engine.feat_audit.export_snapshot_atomic(Path(str(out_path)))
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "output_path": snap.output_path,
                        "entry_count": snap.entry_count,
                        "head_hash": snap.head_hash,
                        "chain_valid": snap.chain_valid,
                        "bytes_written": snap.bytes_written,
                        "exported_at": snap.exported_at,
                    },
                )
                return

            self._send_json(HTTPStatus.NOT_FOUND, {"error": "NOT_FOUND", "path": path})
        except OptimisticLockConflictError as exc:
            self._send_json(
                HTTPStatus.CONFLICT,
                {
                    "error": exc.error_code,
                    "detail": str(exc),
                    "expected_version": exc.expected_version,
                    "actual_version": exc.actual_version,
                },
            )
        except SchemaCycleError as exc:
            self._send_json(
                HTTPStatus.UNPROCESSABLE_ENTITY,
                {"error": "SCHEMA_LINEAGE_CYCLE", "cycle_path": exc.cycle_path, "detail": str(exc)},
            )
        except MicroBatchConflictError as exc:
            self._send_json(
                HTTPStatus.CONFLICT,
                {
                    "error": exc.error_code,
                    "detail": str(exc),
                    "batch_id": exc.batch_id,
                    "existing_hash": exc.existing_hash,
                    "incoming_hash": exc.incoming_hash,
                },
            )
        except (KeyError, ValueError) as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "BAD_REQUEST", "detail": str(exc)})
        except Exception as exc:
            self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": "INTERNAL_ERROR", "detail": str(exc)})


def serve_http(host: str = "0.0.0.0", port: int = 8000, db_path: str | None = None) -> None:
    engine = SugarPanEngine(db_path=db_path)
    server = SugarPanHTTPServer((host, port), engine)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        engine.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Start sugar_pan_feats HTTP JSON server")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--db-path", default=None)
    args = parser.parse_args(argv)
    serve_http(host=args.host, port=args.port, db_path=args.db_path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
