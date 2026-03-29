"""
Canonical Layer 20: API Gateway + Frontend backend contract.
"""
from __future__ import annotations

import base64
import json
import os
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable

from fastapi import Depends, FastAPI, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from pydantic import BaseModel

from bdts.auth import FyersAuthService
from bdts.runtime.runners import BackgroundRunnerManager, default_runner_specs
from bdts.security import SecurityLayer


class _NoopAuthClient:
    def validate_token(self, access_token: str) -> bool:
        exp = _extract_jwt_expiry(access_token)
        if exp is None:
            return False
        return exp > datetime.now(timezone.utc)

    def refresh_token(self, refresh_token: str | None):
        _ = refresh_token
        return None

    def login(self):
        return None


class _NoopTokenStore:
    def __init__(self) -> None:
        token = os.environ.get("FYERS_ACCESS_TOKEN", "").strip()
        expiry = _extract_jwt_expiry(token)
        expires_at = expiry if expiry is not None else datetime.now(timezone.utc)
        self._token_data = {
            "access_token": token,
            "refresh_token": "",
            "expires_at": expires_at.isoformat(),
        }

    def read(self) -> dict[str, Any] | None:
        return dict(self._token_data)

    def write(self, token_data: dict[str, Any], ttl_seconds: int) -> None:
        self._token_data = dict(token_data)
        _ = ttl_seconds


def _extract_jwt_expiry(token: str) -> datetime | None:
    parts = token.split(".")
    if len(parts) < 2:
        return None
    payload = parts[1]
    padding = "=" * (-len(payload) % 4)
    try:
        decoded = base64.urlsafe_b64decode(payload + padding)
        data = json.loads(decoded.decode("utf-8"))
    except Exception:
        return None
    exp = data.get("exp")
    if not isinstance(exp, int):
        return None
    return datetime.fromtimestamp(exp, tz=timezone.utc)


@dataclass
class GatewayState:
    trading_paused: bool = False
    pause_reason: str = ""
    paused_at: str = ""
    latest_performance: dict[str, Any] = field(default_factory=dict)
    background_runners: dict[str, bool] = field(default_factory=dict)


class PauseRequest(BaseModel):
    reason: str = "manual_pause"


class ResumeRequest(BaseModel):
    reason: str = "manual_resume"


def create_app(
    *,
    security_layer: SecurityLayer | None = None,
    auth_service: FyersAuthService | None = None,
    state: GatewayState | None = None,
) -> FastAPI:
    app_state = state or GatewayState()
    sec = security_layer or SecurityLayer({"trust_boundaries": {"external_enforce_ip_whitelist": False}})
    auth = auth_service or FyersAuthService(auth_client=_NoopAuthClient(), token_store=_NoopTokenStore())
    runner_manager = BackgroundRunnerManager(default_runner_specs())

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        started = runner_manager.start_all()
        app_state.background_runners = runner_manager.status_snapshot()
        if started:
            for name in started:
                app_state.background_runners[name] = True
        try:
            yield
        finally:
            runner_manager.stop_all()

    app = FastAPI(title="BDTS API Gateway", version="1.0.0", lifespan=lifespan)

    def _extract_bearer(request: Request) -> str:
        authz = request.headers.get("authorization", "").strip()
        if not authz.lower().startswith("bearer "):
            raise HTTPException(status_code=401, detail="missing bearer token")
        return authz[7:].strip()

    def _authorize(action: str) -> Callable[[Request], dict[str, Any]]:
        def _dep(request: Request) -> dict[str, Any]:
            token = _extract_bearer(request)
            client_ip = request.client.host if request.client else "127.0.0.1"
            decision = sec.authorize_external(
                jwt_token=token,
                client_ip=client_ip,
                action=action,
                resource=request.url.path,
            )
            if not decision.allowed:
                raise HTTPException(status_code=403, detail=decision.reason)
            return decision.audit_event

        return _dep

    @app.get("/health")
    def health() -> dict[str, Any]:
        return {
            "service": "bdts_api_gateway",
            "status": "ok",
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

    @app.get("/health/auth")
    def health_auth() -> dict[str, Any]:
        return auth.health()

    @app.get("/api/v1/system/status")
    def system_status(_: dict[str, Any] = Depends(_authorize("VIEW_DASHBOARD"))) -> dict[str, Any]:
        return {
            "trading_paused": app_state.trading_paused,
            "pause_reason": app_state.pause_reason,
            "paused_at": app_state.paused_at,
            "background_runners": dict(app_state.background_runners),
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "layers_complete_through": 19,
        }

    @app.post("/api/v1/system/control/pause")
    def pause_trading(
        body: PauseRequest,
        _: dict[str, Any] = Depends(_authorize("LIFECYCLE_CONTROL")),
    ) -> dict[str, Any]:
        app_state.trading_paused = True
        app_state.pause_reason = body.reason
        app_state.paused_at = datetime.now(timezone.utc).isoformat()
        return {
            "ok": True,
            "trading_paused": True,
            "reason": body.reason,
            "timestamp": app_state.paused_at,
        }

    @app.post("/api/v1/system/control/resume")
    def resume_trading(
        body: ResumeRequest,
        _: dict[str, Any] = Depends(_authorize("LIFECYCLE_CONTROL")),
    ) -> dict[str, Any]:
        app_state.trading_paused = False
        app_state.pause_reason = body.reason
        app_state.paused_at = ""
        return {
            "ok": True,
            "trading_paused": False,
            "reason": body.reason,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

    @app.get("/api/v1/performance/latest")
    def performance_latest(_: dict[str, Any] = Depends(_authorize("VIEW_METRICS"))) -> dict[str, Any]:
        return {
            "latest": dict(app_state.latest_performance),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

    @app.websocket("/ws/live")
    async def ws_live(websocket: WebSocket, token: str = Query(default="")) -> None:
        await websocket.accept()
        if not token:
            await websocket.send_json({"type": "error", "reason": "missing token"})
            await websocket.close(code=1008)
            return
        decision = sec.authorize_external(
            jwt_token=token,
            client_ip=websocket.client.host if websocket.client else "127.0.0.1",
            action="VIEW_DASHBOARD",
            resource="/ws/live",
        )
        if not decision.allowed:
            await websocket.send_json({"type": "error", "reason": decision.reason})
            await websocket.close(code=1008)
            return

        await websocket.send_json(
            {
                "type": "snapshot",
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "payload": {
                    "trading_paused": app_state.trading_paused,
                    "pause_reason": app_state.pause_reason,
                    "latest_performance": app_state.latest_performance,
                },
            }
        )
        try:
            while True:
                message = await websocket.receive_text()
                if message.lower() == "ping":
                    await websocket.send_json({"type": "pong", "timestamp": datetime.now(timezone.utc).isoformat()})
                else:
                    await websocket.send_json({"type": "ack", "message": message})
        except WebSocketDisconnect:
            return

    return app
