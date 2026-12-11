"""Pure-stdlib HTTP API router and ThreadingHTTPServer for polar convoy pairing."""

from __future__ import annotations

from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from typing import Any
from urllib.parse import parse_qs, urlparse

from .cargo_weight_step import VersionGuardError
from .packice_leg_intake import IntakeError
from .polar_epoch_store import EpochNotFoundError, PolarEpochRule, StoreError, VersionConflictError
from .workflow import PolarConvoyWorkflow


ROUTE_SPECS: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "summary": "Service health and active epoch digest"},
    {"method": "GET", "path": "/routes", "summary": "List registered HTTP API routes"},
    {
        "method": "POST",
        "path": "/api/v1/polar/convoys",
        "summary": "Submit polar convoy candidate batch for alignment and gradient accumulation",
    },
    {
        "method": "GET",
        "path": "/api/v1/polar/state",
        "summary": "Inspect active epoch rule, weights, corridor reductions, and checkpoint",
    },
    {
        "method": "GET",
        "path": "/api/v1/polar/audit",
        "summary": "Query bounded commit history, retractions, and epoch audit trail",
    },
    {
        "method": "POST",
        "path": "/api/v1/polar/rollback",
        "summary": "Roll back active epoch rule and isolate pending micro-batch accumulators",
    },
    {
        "method": "POST",
        "path": "/api/v1/polar/shadow-epochs",
        "summary": "Publish a read-only shadow rule version for trial evaluation",
    },
    {
        "method": "POST",
        "path": "/api/v1/polar/promote-shadow",
        "summary": "Promote a validated shadow epoch to primary with optimistic locking",
    },
    {
        "method": "POST",
        "path": "/api/v1/polar/arbitrate",
        "summary": "Budget-aware switch/hold/rollback verdict with explicit evidence",
    },
    {
        "method": "GET",
        "path": "/api/v1/polar/shadow-state",
        "summary": "Inspect read-only shadow trial corridor accumulations and counters",
    },
)


class PolarApiRouter:
    """Framework-free JSON request dispatcher directly testable without sockets."""

    def __init__(self, workflow: PolarConvoyWorkflow) -> None:
        self._workflow = workflow

    @property
    def workflow(self) -> PolarConvoyWorkflow:
        return self._workflow

    def dispatch(
        self,
        method: str,
        raw_path: str,
        body_bytes: bytes = b"",
    ) -> tuple[int, dict[str, Any]]:
        parsed = urlparse(raw_path)
        path = parsed.path.rstrip("/") or "/"
        query = parse_qs(parsed.query)
        upper_method = method.upper()

        try:
            if upper_method == "GET" and path == "/healthz":
                return HTTPStatus.OK, self._workflow.health()
            if upper_method == "GET" and path == "/routes":
                return HTTPStatus.OK, {"routes": list(ROUTE_SPECS)}
            if upper_method == "GET" and path == "/api/v1/polar/state":
                return HTTPStatus.OK, self._workflow.get_state()
            if upper_method == "GET" and path == "/api/v1/polar/audit":
                limit_str = query.get("limit", ["25"])[0]
                limit = max(1, min(200, int(limit_str)))
                return HTTPStatus.OK, self._workflow.get_audit(limit=limit)
            if upper_method == "POST" and path == "/api/v1/polar/convoys":
                payload = self._decode_json(body_bytes)
                batch_key = payload.get("batch_key", "")
                legs = payload.get("legs")
                if legs is None:
                    raise IntakeError("Request body must include 'legs' list")
                flush = bool(payload.get("flush", True))
                expected_epoch_id = payload.get("expected_epoch_id")
                if expected_epoch_id is not None:
                    expected_epoch_id = str(expected_epoch_id).strip() or None
                shadow_epoch_id = payload.get("shadow_epoch_id")
                if shadow_epoch_id is not None:
                    shadow_epoch_id = str(shadow_epoch_id).strip() or None
                result = self._workflow.submit_convoy_batch(
                    batch_key=batch_key,
                    raw_legs=legs,
                    flush=flush,
                    expected_epoch_id=expected_epoch_id,
                    shadow_epoch_id=shadow_epoch_id,
                )
                return HTTPStatus.OK, result
            if upper_method == "POST" and path == "/api/v1/polar/rollback":
                payload = self._decode_json(body_bytes)
                target_epoch_id = str(payload.get("target_epoch_id", "")).strip()
                if not target_epoch_id:
                    raise IntakeError("Request body must include non-empty 'target_epoch_id'")
                reason = str(payload.get("reason", "api_rollback")).strip() or "api_rollback"
                result = self._workflow.rollback_epoch(
                    target_epoch_id=target_epoch_id,
                    reason=reason,
                )
                return HTTPStatus.OK, result
            if upper_method == "POST" and path == "/api/v1/polar/shadow-epochs":
                payload = self._decode_json(body_bytes)
                result = self._publish_shadow_epoch(payload)
                return HTTPStatus.OK, result
            if upper_method == "POST" and path == "/api/v1/polar/promote-shadow":
                payload = self._decode_json(body_bytes)
                shadow_epoch_id = str(payload.get("shadow_epoch_id", "")).strip()
                if not shadow_epoch_id:
                    raise IntakeError("Request body must include non-empty 'shadow_epoch_id'")
                expected_version = int(payload.get("expected_version", -1))
                reason = str(payload.get("reason", "shadow_promotion")).strip() or "shadow_promotion"
                result = self._workflow.promote_shadow_epoch(
                    shadow_epoch_id=shadow_epoch_id,
                    expected_version=expected_version,
                    reason=reason,
                )
                return HTTPStatus.OK, result
            if upper_method == "POST" and path == "/api/v1/polar/arbitrate":
                payload = self._decode_json(body_bytes)
                shadow_epoch_id = str(payload.get("shadow_epoch_id", "")).strip()
                if not shadow_epoch_id:
                    raise IntakeError("Request body must include non-empty 'shadow_epoch_id'")
                primary_regression = bool(payload.get("primary_regression", False))
                result = self._workflow.arbitrate_shadow(
                    shadow_epoch_id=shadow_epoch_id,
                    primary_regression=primary_regression,
                )
                return HTTPStatus.OK, result
            if upper_method == "GET" and path == "/api/v1/polar/shadow-state":
                shadow_epoch_id = query.get("shadow_epoch_id", [""])[0].strip()
                if not shadow_epoch_id:
                    raise IntakeError("Query string must include non-empty 'shadow_epoch_id'")
                return HTTPStatus.OK, self._workflow.get_shadow_state(shadow_epoch_id)
            return HTTPStatus.NOT_FOUND, {
                "error": "route_not_found",
                "method": upper_method,
                "path": path,
            }
        except (IntakeError, ValueError) as exc:
            return HTTPStatus.BAD_REQUEST, {"error": "bad_request", "detail": str(exc)}
        except EpochNotFoundError as exc:
            return HTTPStatus.NOT_FOUND, {"error": "epoch_not_found", "detail": str(exc)}
        except (VersionConflictError, VersionGuardError) as exc:
            return HTTPStatus.CONFLICT, {"error": "version_conflict", "detail": str(exc)}
        except StoreError as exc:
            return HTTPStatus.INTERNAL_SERVER_ERROR, {"error": "store_error", "detail": str(exc)}

    def _decode_json(self, body_bytes: bytes) -> dict[str, Any]:
        if not body_bytes:
            raise IntakeError("Empty JSON request body")
        try:
            decoded = json.loads(body_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise IntakeError(f"Invalid JSON payload: {exc}") from exc
        if not isinstance(decoded, dict):
            raise IntakeError("JSON request body must be an object")
        return decoded

    def _publish_shadow_epoch(self, payload: dict[str, Any]) -> dict[str, Any]:
        required = (
            "epoch_id",
            "expected_version",
            "watermark_ts",
            "baseline_resistance_kpa",
            "max_drift_kpa",
            "temperature",
            "learning_rate",
            "max_grad_norm",
            "decay_rate",
        )
        missing = [key for key in required if key not in payload]
        if missing:
            raise IntakeError(f"Missing shadow epoch fields: {', '.join(missing)}")
        active = self._workflow.store.get_active_epoch()
        try:
            rule = PolarEpochRule(
                epoch_id=str(payload["epoch_id"]).strip(),
                version=int(payload.get("version", 0)) or 0,
                watermark_ts=int(payload["watermark_ts"]),
                baseline_resistance_kpa=float(payload["baseline_resistance_kpa"]),
                max_drift_kpa=float(payload["max_drift_kpa"]),
                temperature=float(payload["temperature"]),
                learning_rate=float(payload["learning_rate"]),
                max_grad_norm=float(payload["max_grad_norm"]),
                decay_rate=float(payload["decay_rate"]),
                is_active=False,
                mode="shadow",
                parent_epoch_id=str(
                    payload.get("parent_epoch_id") or active.epoch_id
                ).strip()
                or active.epoch_id,
                activation_reason=str(payload.get("activation_reason", "shadow_trial")),
            )
        except (TypeError, ValueError) as exc:
            raise IntakeError(f"Invalid shadow epoch field value: {exc}") from exc
        result = self._workflow.publish_epoch(
            rule=rule,
            expected_version=int(payload["expected_version"]),
            activate=False,
        )
        result["shadow_mode"] = True
        return result


def create_http_server(
    host: str = "127.0.0.1",
    port: int = 8000,
    workflow: PolarConvoyWorkflow | None = None,
) -> ThreadingHTTPServer:
    """Create a ThreadingHTTPServer wired to PolarApiRouter."""
    active_workflow = workflow or PolarConvoyWorkflow(":memory:")
    router = PolarApiRouter(active_workflow)

    class _PolarRequestHandler(BaseHTTPRequestHandler):
        def _handle(self) -> None:
            length = int(self.headers.get("Content-Length", "0") or "0")
            body = self.rfile.read(length) if length > 0 else b""
            status, payload = router.dispatch(self.command, self.path, body)
            raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(int(status))
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            self._handle()

        def do_POST(self) -> None:
            self._handle()

        def log_message(self, format: str, *args: Any) -> None:
            return

    server = ThreadingHTTPServer((host, port), _PolarRequestHandler)
    return server
