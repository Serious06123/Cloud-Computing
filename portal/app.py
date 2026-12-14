"""FastAPI Application for Enterprise Cold-Chain Operations Portal.

Features:
  - Swagger OpenAPI at /docs with OAuth2 password flow (/api/auth/token) + Cookie/Bearer auth (/api/auth/login)
  - Strictly backend-enforced RBAC Least Privilege + Site Scope Isolation + Separation of Duties
  - Filtered Server-Sent Events (/api/stream) with instant disconnect on user logout/deactivation
  - Strict GDP Incident state machine (OPEN -> ACKNOWLEDGED -> QUARANTINED -> CLOSED_RELEASED/CLOSED_REJECTED)
  - Database WORM Immutability + SHA-256 Hash Chain verification + GDP Export + Hot PostgreSQL Backup
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import json
import os
from pathlib import Path
import re
import threading
import time
from typing import Any, Literal

from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response, status
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.security import OAuth2PasswordRequestForm
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field
from sqlalchemy import desc, func, select

from portal import (
    ACTIVE_INCIDENT_STATUSES,
    INCIDENT_ACK,
    INCIDENT_CLOSED_REJECTED,
    INCIDENT_CLOSED_RELEASED,
    INCIDENT_OPEN,
    INCIDENT_QUARANTINED,
    ROLE_ADMIN,
    ROLE_OPERATOR,
    ROLE_QA,
    SITE_ALL,
    __version__,
)
from portal.auth import (
    RBAC_PERMISSION_MATRIX,
    SESSION_COOKIE_NAME,
    TOKEN_TTL_SECONDS,
    AuthManager,
    build_auth_dependencies,
    client_ip,
)
from portal.cloud_health import CloudHealthPoller
from portal.database import (
    AuditLog,
    Device,
    DlqEvent,
    Incident,
    PortalDatabase,
    TelemetryReading,
    User,
    compute_mkt,
    hash_password,
    utc_now_ts,
    verify_password,
)
from portal.kafka_worker import PortalKafkaWorker
from portal.ops_runner import CloudOpsManager, parse_ssh_auth_logs

BACKUP_FILENAME_RE = re.compile(r"^[A-Za-z0-9._-]+\.(sql\.gz|json\.gz)$")
USERNAME_RE = re.compile(r"^[a-z0-9._-]{3,32}$")


class LoginRequest(BaseModel):
    username: str = Field(..., min_length=2, max_length=64)
    password: str = Field(..., min_length=4, max_length=128)


class AckIncidentRequest(BaseModel):
    note: str = Field(..., min_length=3, max_length=500, description="Ghi chú kiểm tra ban đầu tại kho")


class QuarantineIncidentRequest(BaseModel):
    quarantine_lot: str = Field(..., min_length=2, max_length=128, description="Mã lô vaccine/dược phẩm cần cách ly")
    note: str = Field(..., min_length=3, max_length=500, description="Vị trí tủ cách ly hoặc hành động xử lý tạm")


class QaResolveRequest(BaseModel):
    decision: Literal["RELEASE", "REJECT"]
    capa_root_cause: str = Field(..., min_length=10, max_length=1000, description="Phân tích nguyên nhân gốc (5 Whys)")
    capa_action: str = Field(..., min_length=10, max_length=1000, description="Hành động khắc phục & phòng ngừa (CAPA)")


class MaintenanceToggleRequest(BaseModel):
    enabled: bool
    reason: str = Field(default="Hiệu chuẩn / bảo trì định kỳ", max_length=250)
    duration_minutes: int = Field(default=30, ge=5, le=480)


class DemoInjectRequest(BaseModel):
    event_kind: Literal["temp", "lwt_offline", "dlq", "node_toggle"]
    device_id: str = "hcm-fridge-01"
    temp: float = 9.4
    node_name: str = "iot-kafka-2"
    node_up: bool = False


class OpsRunScriptRequest(BaseModel):
    script: Literal["exp9_security_audit", "unit_tests", "kafka_topic_offsets"]


class OpsMqttTriggerRequest(BaseModel):
    scenario: Literal["normal_batch", "overtemp_spike", "poison_pill_dlq", "lwt_disconnect"]


class CreateUserRequest(BaseModel):
    username: str = Field(..., min_length=3, max_length=32)
    display_name: str = Field(..., min_length=2, max_length=120)
    password: str = Field(..., min_length=8, max_length=128)
    role: Literal["operator", "qa", "admin"]
    site_scope: Literal["site-hcm", "site-hn", "ALL"] = "site-hcm"


class UpdateUserRequest(BaseModel):
    display_name: str | None = Field(default=None, min_length=2, max_length=120)
    role: Literal["operator", "qa", "admin"] | None = None
    site_scope: Literal["site-hcm", "site-hn", "ALL"] | None = None
    new_password: str | None = Field(default=None, min_length=8, max_length=128)


class SSEEventBus:
    """Thread-safe Server-Sent Events broadcaster with strict per-user site_scope & role filtering."""

    def __init__(self, max_clients: int = 50, queue_size: int = 100):
        self.max_clients = max_clients
        self.queue_size = queue_size
        self._lock = threading.Lock()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._subscribers: list[dict[str, Any]] = []

    def bind_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        with self._lock:
            self._loop = loop

    def subscribe(self, user_id: int, role: str, site_scope: str) -> dict[str, Any]:
        with self._lock:
            if len(self._subscribers) >= self.max_clients:
                raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="Too many active SSE streams")
            sub = {
                "user_id": user_id,
                "role": role,
                "site_scope": site_scope,
                "queue": asyncio.Queue(maxsize=self.queue_size),
            }
            self._subscribers.append(sub)
            return sub

    def unsubscribe(self, sub: dict[str, Any]) -> None:
        with self._lock:
            try:
                self._subscribers.remove(sub)
            except ValueError:
                pass

    def disconnect_user(self, user_id: int) -> int:
        """Immediately terminate all open SSE streams owned by user_id (on logout or Admin lock)."""
        with self._lock:
            loop = self._loop
            targets = [s for s in self._subscribers if s["user_id"] == user_id]
        if loop is None:
            return 0
        for sub in targets:
            loop.call_soon_threadsafe(self._push_nowait, sub["queue"], None)
        return len(targets)

    def publish(self, event: dict[str, Any]) -> None:
        """Broadcast event from any thread to matching subscribers only."""
        ev_type = event.get("type", "message")
        ev_site = event.get("site_id", SITE_ALL)
        with self._lock:
            loop = self._loop
            subs = list(self._subscribers)
        if loop is None or not subs:
            return

        for sub in subs:
            if not self._allowed_for_subscriber(sub, ev_type, ev_site):
                continue
            loop.call_soon_threadsafe(self._push_nowait, sub["queue"], event)

    @staticmethod
    def _allowed_for_subscriber(sub: dict[str, Any], ev_type: str, ev_site: str) -> bool:
        if ev_type == "audit":
            return sub["role"] in (ROLE_QA, ROLE_ADMIN)
        if ev_type == "ha_status":
            return True
        if sub["site_scope"] == SITE_ALL:
            return True
        return ev_site == sub["site_scope"]

    @staticmethod
    def _push_nowait(q: asyncio.Queue, item: Any) -> None:
        if q.full():
            try:
                q.get_nowait()
            except asyncio.QueueEmpty:
                pass
        try:
            q.put_nowait(item)
        except asyncio.QueueFull:
            pass


def create_app(
    *,
    database_url: str | None = None,
    kafka_bootstrap: str | None = None,
    haproxy_stats_url: str | None = None,
    backup_dir: str | Path | None = None,
    secret_key: str | None = None,
    demo_mode: bool | None = None,
    start_workers: bool = True,
    static_dir: str | Path | None = None,
) -> FastAPI:
    db_url = database_url or os.getenv("DATABASE_URL") or "sqlite:///data/portal.db"
    kafka_bs = kafka_bootstrap if kafka_bootstrap is not None else os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092,localhost:9093,localhost:9094")
    hap_url = haproxy_stats_url if haproxy_stats_url is not None else os.getenv("HAPROXY_STATS_URL", "http://74.176.209.42:8404/stats;csv")
    bkp_dir = Path(backup_dir or os.getenv("BACKUP_DIR") or "data/backups")
    is_demo = demo_mode if demo_mode is not None else (os.getenv("PORTAL_DEMO_MODE", "false").lower() in ("1", "true", "yes"))
    demo_hints_enabled = os.getenv("PORTAL_DEMO_HINTS", "true").lower() in ("1", "true", "yes")
    cookie_secure = os.getenv("COOKIE_SECURE", "false").lower() in ("1", "true", "yes")
    webhook_url = os.getenv("ALERT_WEBHOOK_URL", "")

    portal_db = PortalDatabase(db_url, backup_dir=bkp_dir)
    portal_db.init_schema_and_seed()

    auth_mgr = AuthManager(secret_key=secret_key, cookie_secure=cookie_secure)
    sse_bus = SSEEventBus()

    health_poller = CloudHealthPoller(
        portal_db=portal_db,
        kafka_bootstrap=kafka_bs,
        haproxy_stats_url=hap_url,
        poll_interval_sec=3.0,
        demo_mode=is_demo,
        on_update=lambda snap: sse_bus.publish({"type": "ha_status", "site_id": SITE_ALL, "data": snap}),
    )
    kafka_worker = PortalKafkaWorker(
        portal_db=portal_db,
        kafka_bootstrap=kafka_bs,
        demo_mode=is_demo,
        webhook_url=webhook_url,
        on_event=sse_bus.publish,
    )
    ops_mgr = CloudOpsManager(
        app_root=Path(__file__).resolve().parent.parent,
        kafka_bootstrap=kafka_bs,
        edge_host=os.getenv("MQTT_EDGE_HOST", "74.176.209.42"),
        cafile=os.getenv("MQTT_CAFILE", "mosquitto/certs/ca.crt"),
        host_log_dir=os.getenv("HOST_LOG_DIR", "/host_logs"),
    )

    get_current_user, require_roles, enforce_site_scope = build_auth_dependencies(portal_db, auth_mgr)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        sse_bus.bind_loop(asyncio.get_running_loop())
        if start_workers:
            health_poller.start()
            kafka_worker.start()
            auto_live = os.getenv("PORTAL_AUTO_LIVE_FEED", "false").lower() in ("1", "true", "yes")
            if auto_live and not is_demo and Path(ops_mgr.cafile).is_file():
                def _boot_live_feed():
                    time.sleep(2.5)
                    try:
                        interval = float(os.getenv("PORTAL_LIVE_FEED_INTERVAL", "3.0"))
                        ops_mgr.start_live_feed(interval_sec=interval)
                    except Exception:
                        pass
                threading.Thread(target=_boot_live_feed, name="portal-auto-live-feed", daemon=True).start()
        try:
            yield
        finally:
            ops_mgr.stop_live_feed()
            ops_mgr.stop_bridge()
            if start_workers:
                kafka_worker.stop()
                health_poller.stop()

    app = FastAPI(
        title="Enterprise Cold-Chain Operations Portal",
        description=(
            "Hệ thống Quản lý Chuỗi lạnh Dược phẩm 2-VM Azure (MQTT TLSv1.3 + HAProxy + Kafka 3-Broker KRaft + PostgreSQL 16 WORM). "
            "Hỗ trợ RBAC Least Privilege, Separation of Duties, GDP Incident/CAPA & SHA-256 Immutable Audit Trail."
        ),
        version=__version__,
        lifespan=lifespan,
    )

    # Expose internal handles for tests & diagnostics
    app.state.portal_db = portal_db
    app.state.auth_mgr = auth_mgr
    app.state.sse_bus = sse_bus
    app.state.health_poller = health_poller
    app.state.kafka_worker = kafka_worker
    app.state.ops_mgr = ops_mgr
    app.state.demo_mode = is_demo

    @app.middleware("http")
    async def security_headers_middleware(request: Request, call_next):
        resp = await call_next(request)
        resp.headers["X-Content-Type-Options"] = "nosniff"
        resp.headers["X-Frame-Options"] = "DENY"
        resp.headers["Referrer-Policy"] = "same-origin"
        if request.url.path.startswith("/api/"):
            resp.headers["Cache-Control"] = "no-store"
        return resp

    # ------------------------------------------------------------------
    # Health & Public Metadata
    # ------------------------------------------------------------------
    @app.get("/api/health", tags=["System"])
    def api_health():
        db_h = portal_db.check_db_health()
        return {
            "status": "ok" if db_h["status"] == "UP" else "degraded",
            "version": __version__,
            "demo_mode": is_demo,
            "demo_hints_enabled": demo_hints_enabled,
            "database": db_h,
        }

    # ------------------------------------------------------------------
    # Authentication (JSON Cookie/Bearer + OAuth2 Form for Swagger /docs)
    # ------------------------------------------------------------------
    def _authenticate(request: Request, username: str, password: str) -> tuple[User, str]:
        ip = client_ip(request)
        if not auth_mgr.check_rate_limit(ip, username):
            portal_db.record_security_audit(
                actor_username=username,
                actor_role="anonymous",
                action="LOGIN_RATE_LIMITED",
                target_type="auth",
                target_id=username,
                site_id=SITE_ALL,
                ip_address=ip,
                details={"reason": "too_many_failed_attempts"},
            )
            raise HTTPException(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                detail="Too many failed login attempts. Try again in 5 minutes.",
            )

        with portal_db.read_session() as db:
            user = db.scalar(select(User).where(User.username == username))

        if not user or not verify_password(password, user.password_hash):
            auth_mgr.record_failed_login(ip, username)
            portal_db.record_security_audit(
                actor_username=username,
                actor_role="anonymous",
                action="LOGIN_FAILED",
                target_type="auth",
                target_id=username,
                site_id=SITE_ALL,
                ip_address=ip,
                details={"reason": "invalid_credentials"},
            )
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid username or password")

        if not user.is_active:
            portal_db.record_security_audit(
                actor_username=user.username,
                actor_role=user.role,
                action="LOGIN_BLOCKED_INACTIVE",
                target_type="auth",
                target_id=user.username,
                site_id=user.site_scope,
                ip_address=ip,
                details={"reason": "account_disabled"},
            )
            raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Account has been deactivated by Admin")

        auth_mgr.clear_failed_logins(ip, username)
        token, _ = auth_mgr.issue_token(user)
        audit = portal_db.record_security_audit(
            actor_username=user.username,
            actor_role=user.role,
            action="LOGIN_SUCCESS",
            target_type="auth",
            target_id=user.username,
            site_id=user.site_scope,
            ip_address=ip,
            details={"site_scope": user.site_scope},
        )
        sse_bus.publish({"type": "audit", "site_id": user.site_scope, "data": audit})
        return user, token

    @app.post("/api/auth/login", tags=["Auth"])
    def api_login(body: LoginRequest, request: Request, response: Response):
        user, token = _authenticate(request, body.username.strip(), body.password)
        response.set_cookie(
            key=SESSION_COOKIE_NAME,
            value=token,
            httponly=True,
            samesite="lax",
            secure=auth_mgr.cookie_secure,
            max_age=TOKEN_TTL_SECONDS,
            path="/",
        )
        return {"access_token": token, "token_type": "bearer", "user": user.to_public_dict()}

    @app.post("/api/auth/token", tags=["Auth"])
    def api_oauth_token(request: Request, form_data: OAuth2PasswordRequestForm = Depends()):
        """OAuth2 Password Flow endpoint powering Swagger UI Authorize button."""
        user, token = _authenticate(request, form_data.username.strip(), form_data.password)
        return {"access_token": token, "token_type": "bearer", "user": user.to_public_dict()}

    @app.post("/api/auth/logout", tags=["Auth"])
    def api_logout(request: Request, response: Response, current_user: dict[str, Any] = Depends(get_current_user)):
        auth_mgr.revoke_token(current_user["_token_payload"])
        sse_bus.disconnect_user(int(current_user["id"]))
        response.delete_cookie(SESSION_COOKIE_NAME, path="/")
        audit = portal_db.record_security_audit(
            actor_username=current_user["username"],
            actor_role=current_user["role"],
            action="LOGOUT",
            target_type="auth",
            target_id=current_user["username"],
            site_id=current_user["site_scope"],
            ip_address=client_ip(request),
            details={"sse_disconnected": True},
        )
        sse_bus.publish({"type": "audit", "site_id": current_user["site_scope"], "data": audit})
        return {"ok": True}

    @app.get("/api/auth/me", tags=["Auth"])
    def api_me(current_user: dict[str, Any] = Depends(get_current_user)):
        public = {k: v for k, v in current_user.items() if not k.startswith("_")}
        return {"user": public, "demo_mode": is_demo, "rbac_matrix": RBAC_PERMISSION_MATRIX}

    # ------------------------------------------------------------------
    # Live Dashboard, Telemetry, Cloud HA Status & Filtered SSE
    # ------------------------------------------------------------------
    @app.get("/api/dashboard", tags=["Operations"])
    def api_dashboard(current_user: dict[str, Any] = Depends(get_current_user)):
        scope = current_user["site_scope"]
        with portal_db.read_session() as db:
            dev_stmt = select(Device).order_by(Device.site_id, Device.device_id)
            inc_stmt = select(Incident).order_by(Incident.opened_at.desc()).limit(50)
            dlq_stmt = select(func.count(DlqEvent.id))
            if scope != SITE_ALL:
                dev_stmt = dev_stmt.where(Device.site_id == scope)
                inc_stmt = inc_stmt.where(Incident.site_id == scope)
                dlq_stmt = dlq_stmt.where(DlqEvent.site_id == scope)

            devices = [d.to_dict() for d in db.scalars(dev_stmt)]
            incidents = [i.to_dict() for i in db.scalars(inc_stmt)]
            dlq_count = int(db.scalar(dlq_stmt) or 0)

        active_incs = [i for i in incidents if i["status"] in ACTIVE_INCIDENT_STATUSES]
        p1_count = sum(1 for i in active_incs if i["severity"] == "P1_CRITICAL")
        p2_count = sum(1 for i in active_incs if i["severity"] == "P2_WARNING")
        online_count = sum(1 for d in devices if d["status"] == "ONLINE")
        quarantined_count = sum(1 for d in devices if d["quarantine_status"] in ("QUARANTINED", "AUTO_HOLD"))

        return {
            "scope": scope,
            "kpis": {
                "total_devices": len(devices),
                "online_devices": online_count,
                "active_incidents": len(active_incs),
                "p1_critical": p1_count,
                "p2_warning": p2_count,
                "quarantined_devices": quarantined_count,
                "dlq_blocked": dlq_count,
            },
            "devices": devices,
            "recent_incidents": incidents[:15],
            "ha_status": health_poller.get_snapshot(),
        }

    @app.get("/api/telemetry", tags=["Operations"])
    def api_telemetry(
        request: Request,
        device_id: str | None = Query(default=None),
        site_id: str | None = Query(default=None),
        limit: int = Query(default=120, ge=1, le=500),
        current_user: dict[str, Any] = Depends(get_current_user),
    ):
        scope = current_user["site_scope"]
        with portal_db.read_session() as db:
            if site_id:
                enforce_site_scope(request, current_user, site_id, target_id=site_id, action_label="READ_TELEMETRY")
            if device_id:
                dev = db.get(Device, device_id)
                if dev is not None:
                    enforce_site_scope(request, current_user, dev.site_id, target_id=device_id, action_label="READ_TELEMETRY")
                elif scope != SITE_ALL:
                    # Infer site from prefix to reject cross-site probes even for unknown IDs
                    inferred = "site-hn" if "hn" in device_id.lower() else ("site-hcm" if "hcm" in device_id.lower() else scope)
                    enforce_site_scope(request, current_user, inferred, target_id=device_id, action_label="READ_TELEMETRY")

            stmt = select(TelemetryReading).order_by(desc(TelemetryReading.recorded_at)).limit(limit)
            if scope != SITE_ALL:
                stmt = stmt.where(TelemetryReading.site_id == scope)
            if site_id:
                stmt = stmt.where(TelemetryReading.site_id == site_id)
            if device_id:
                stmt = stmt.where(TelemetryReading.device_id == device_id)

            rows = [r.to_dict() for r in db.scalars(stmt)]
            rows.reverse()
            return {"count": len(rows), "readings": rows}

    @app.get("/api/ha-status", tags=["Cloud HA"])
    def api_ha_status(current_user: dict[str, Any] = Depends(get_current_user)):
        return health_poller.get_snapshot()

    @app.get("/api/stream", tags=["Operations"])
    async def api_stream(request: Request, current_user: dict[str, Any] = Depends(get_current_user)):
        sub = sse_bus.subscribe(int(current_user["id"]), current_user["role"], current_user["site_scope"])

        async def _event_generator():
            try:
                yield f"event: connected\ndata: {json.dumps({'user': current_user['username'], 'scope': current_user['site_scope']})}\n\n"
                while True:
                    if await request.is_disconnected():
                        break
                    try:
                        item = await asyncio.wait_for(sub["queue"].get(), timeout=15.0)
                    except asyncio.TimeoutError:
                        yield ": keepalive\n\n"
                        continue
                    if item is None:
                        yield f"event: revoked\ndata: {json.dumps({'reason': 'session_revoked'})}\n\n"
                        break
                    ev_type = item.get("type", "message")
                    yield f"event: {ev_type}\ndata: {json.dumps(item, ensure_ascii=False)}\n\n"
            finally:
                sse_bus.unsubscribe(sub)

        return StreamingResponse(
            _event_generator(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no", "Connection": "keep-alive"},
        )

    # ------------------------------------------------------------------
    # GDP Incident Workflow (Alert -> Ack -> Quarantine -> QA CAPA) & Maintenance
    # ------------------------------------------------------------------
    @app.get("/api/incidents", tags=["GDP Incidents"])
    def api_list_incidents(
        request: Request,
        status_filter: str | None = Query(default=None),
        site_id: str | None = Query(default=None),
        current_user: dict[str, Any] = Depends(get_current_user),
    ):
        scope = current_user["site_scope"]
        if site_id:
            enforce_site_scope(request, current_user, site_id, target_id=site_id, action_label="LIST_INCIDENTS")
        with portal_db.read_session() as db:
            stmt = select(Incident).order_by(Incident.opened_at.desc()).limit(200)
            if scope != SITE_ALL:
                stmt = stmt.where(Incident.site_id == scope)
            if site_id:
                stmt = stmt.where(Incident.site_id == site_id)
            if status_filter == "ACTIVE":
                stmt = stmt.where(Incident.status.in_(ACTIVE_INCIDENT_STATUSES))
            elif status_filter:
                stmt = stmt.where(Incident.status == status_filter)
            return {"incidents": [i.to_dict() for i in db.scalars(stmt)]}

    @app.post("/api/incidents/{incident_id}/ack", tags=["GDP Incidents"])
    def api_ack_incident(
        incident_id: int,
        body: AckIncidentRequest,
        request: Request,
        current_user: dict[str, Any] = Depends(require_roles(ROLE_OPERATOR, action_label="INCIDENT_ACK")),
    ):
        with portal_db.read_session() as db:
            inc_check = db.get(Incident, incident_id)
        if not inc_check:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Incident not found")
        enforce_site_scope(request, current_user, inc_check.site_id, target_id=f"incident:{incident_id}", action_label="INCIDENT_ACK")

        with portal_db.write_session() as db:
            inc = db.get(Incident, incident_id)
            if not inc:
                raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Incident not found")
            if inc.status != INCIDENT_OPEN:
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=f"Invalid state transition: cannot ACK incident in status '{inc.status}' (requires OPEN).",
                )
            now_ts = utc_now_ts()
            inc.status = INCIDENT_ACK
            inc.ack_by = current_user["username"]
            inc.ack_at = now_ts
            inc.ack_note = body.note.strip()
            inc.updated_at = now_ts
            audit = portal_db.append_audit_log(
                db,
                actor_username=current_user["username"],
                actor_role=current_user["role"],
                action="INCIDENT_ACKNOWLEDGED",
                target_type="incident",
                target_id=str(inc.id),
                site_id=inc.site_id,
                ip_address=client_ip(request),
                details={"device_id": inc.device_id, "note": inc.ack_note},
            ).to_dict()
            inc_dict = inc.to_dict()

        sse_bus.publish({"type": "incident", "site_id": inc_dict["site_id"], "data": inc_dict})
        sse_bus.publish({"type": "audit", "site_id": inc_dict["site_id"], "data": audit})
        return {"incident": inc_dict, "audit": audit}

    @app.post("/api/incidents/{incident_id}/quarantine", tags=["GDP Incidents"])
    def api_quarantine_incident(
        incident_id: int,
        body: QuarantineIncidentRequest,
        request: Request,
        current_user: dict[str, Any] = Depends(require_roles(ROLE_OPERATOR, action_label="INCIDENT_QUARANTINE")),
    ):
        with portal_db.read_session() as db:
            inc_check = db.get(Incident, incident_id)
        if not inc_check:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Incident not found")
        enforce_site_scope(request, current_user, inc_check.site_id, target_id=f"incident:{incident_id}", action_label="INCIDENT_QUARANTINE")

        with portal_db.write_session() as db:
            inc = db.get(Incident, incident_id)
            if not inc:
                raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Incident not found")
            if inc.status not in (INCIDENT_OPEN, INCIDENT_ACK):
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=f"Invalid state transition: cannot QUARANTINE incident in status '{inc.status}'.",
                )
            now_ts = utc_now_ts()
            inc.status = INCIDENT_QUARANTINED
            inc.quarantine_lot = body.quarantine_lot.strip()
            inc.quarantined_by = current_user["username"]
            inc.quarantined_at = now_ts
            inc.quarantine_note = body.note.strip()
            inc.updated_at = now_ts
            dev = db.get(Device, inc.device_id)
            if dev:
                dev.quarantine_status = "QUARANTINED"
            audit = portal_db.append_audit_log(
                db,
                actor_username=current_user["username"],
                actor_role=current_user["role"],
                action="INCIDENT_QUARANTINED",
                target_type="incident",
                target_id=str(inc.id),
                site_id=inc.site_id,
                ip_address=client_ip(request),
                details={
                    "device_id": inc.device_id,
                    "quarantine_lot": inc.quarantine_lot,
                    "note": inc.quarantine_note,
                },
            ).to_dict()
            inc_dict = inc.to_dict()
            dev_dict = dev.to_dict() if dev else None

        sse_bus.publish({"type": "incident", "site_id": inc_dict["site_id"], "data": inc_dict})
        if dev_dict:
            sse_bus.publish({"type": "device_status", "site_id": dev_dict["site_id"], "data": dev_dict})
        sse_bus.publish({"type": "audit", "site_id": inc_dict["site_id"], "data": audit})
        return {"incident": inc_dict, "audit": audit}

    @app.post("/api/incidents/{incident_id}/qa-resolve", tags=["GDP Incidents"])
    def api_qa_resolve_incident(
        incident_id: int,
        body: QaResolveRequest,
        request: Request,
        current_user: dict[str, Any] = Depends(require_roles(ROLE_QA, action_label="QA_RESOLVE_CAPA")),
    ):
        with portal_db.write_session() as db:
            inc = db.get(Incident, incident_id)
            if not inc:
                raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Incident not found")
            if inc.status != INCIDENT_QUARANTINED:
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=(
                        f"GDP Workflow Violation: QA disposition requires status 'QUARANTINED' "
                        f"(current: '{inc.status}'). Operator must quarantine the lot first."
                    ),
                )
            now_ts = utc_now_ts()
            # Freeze final USP <1079> MKT over the excursion window
            temps = list(
                db.scalars(
                    select(TelemetryReading.temp).where(
                        TelemetryReading.device_id == inc.device_id,
                        TelemetryReading.recorded_at >= inc.opened_at - 1.0,
                        TelemetryReading.recorded_at <= now_ts,
                    )
                )
            )
            if temps:
                inc.mkt_celsius = compute_mkt(temps)

            inc.qa_decision = body.decision
            inc.qa_by = current_user["username"]
            inc.qa_at = now_ts
            inc.capa_root_cause = body.capa_root_cause.strip()
            inc.capa_action = body.capa_action.strip()
            inc.status = INCIDENT_CLOSED_RELEASED if body.decision == "RELEASE" else INCIDENT_CLOSED_REJECTED
            inc.updated_at = now_ts

            dev = db.get(Device, inc.device_id)
            if dev:
                dev.quarantine_status = "CLEAR"

            audit = portal_db.append_audit_log(
                db,
                actor_username=current_user["username"],
                actor_role=current_user["role"],
                action=f"QA_CAPA_{body.decision}",
                target_type="incident",
                target_id=str(inc.id),
                site_id=inc.site_id,
                ip_address=client_ip(request),
                details={
                    "device_id": inc.device_id,
                    "quarantine_lot": inc.quarantine_lot,
                    "decision": body.decision,
                    "mkt_celsius": inc.mkt_celsius,
                    "capa_root_cause": inc.capa_root_cause,
                    "capa_action": inc.capa_action,
                },
            ).to_dict()
            inc_dict = inc.to_dict()
            dev_dict = dev.to_dict() if dev else None

        sse_bus.publish({"type": "incident", "site_id": inc_dict["site_id"], "data": inc_dict})
        if dev_dict:
            sse_bus.publish({"type": "device_status", "site_id": dev_dict["site_id"], "data": dev_dict})
        sse_bus.publish({"type": "audit", "site_id": inc_dict["site_id"], "data": audit})
        return {"incident": inc_dict, "audit": audit}

    @app.post("/api/devices/{device_id}/maintenance", tags=["Operations"])
    def api_toggle_maintenance(
        device_id: str,
        body: MaintenanceToggleRequest,
        request: Request,
        current_user: dict[str, Any] = Depends(require_roles(ROLE_ADMIN, action_label="DEVICE_MAINTENANCE")),
    ):
        with portal_db.write_session() as db:
            dev = db.get(Device, device_id)
            if not dev:
                raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Device not found")
            now_ts = utc_now_ts()
            was_enabled = dev.is_in_maintenance(now_ts)
            dev.maintenance_mode = body.enabled
            if body.enabled:
                dev.maintenance_reason = body.reason.strip()
                dev.maintenance_until = round(now_ts + body.duration_minutes * 60.0, 3)
            else:
                dev.maintenance_reason = None
                dev.maintenance_until = None

            audit = portal_db.append_audit_log(
                db,
                actor_username=current_user["username"],
                actor_role=current_user["role"],
                action="MAINTENANCE_ENABLED" if body.enabled else "MAINTENANCE_DISABLED",
                target_type="device",
                target_id=dev.device_id,
                site_id=dev.site_id,
                ip_address=client_ip(request),
                details={
                    "enabled": body.enabled,
                    "reason": body.reason if body.enabled else "exited_maintenance",
                    "duration_minutes": body.duration_minutes if body.enabled else 0,
                },
            ).to_dict()
            dev_dict = dev.to_dict()

        if was_enabled and not body.enabled:
            kafka_worker.reset_device_baseline_sample(device_id)

        sse_bus.publish({"type": "device_status", "site_id": dev_dict["site_id"], "data": dev_dict})
        sse_bus.publish({"type": "audit", "site_id": dev_dict["site_id"], "data": audit})
        return {"device": dev_dict, "audit": audit}

    # ------------------------------------------------------------------
    # Immutable Audit Trail (SHA-256), WORM Guard, GDP Export & Hot Backup
    # ------------------------------------------------------------------
    @app.get("/api/audit", tags=["Audit & Compliance"])
    def api_list_audit(
        limit: int = Query(default=100, ge=1, le=500),
        current_user: dict[str, Any] = Depends(require_roles(ROLE_QA, ROLE_ADMIN, action_label="READ_AUDIT_TRAIL")),
    ):
        with portal_db.read_session() as db:
            rows = [
                a.to_dict()
                for a in db.scalars(select(AuditLog).order_by(AuditLog.chain_seq.desc()).limit(limit))
            ]
        return {"count": len(rows), "audit_logs": rows}

    @app.get("/api/audit/verify", tags=["Audit & Compliance"])
    def api_verify_audit(
        request: Request,
        current_user: dict[str, Any] = Depends(require_roles(ROLE_QA, ROLE_ADMIN, action_label="VERIFY_AUDIT_CHAIN")),
    ):
        result = portal_db.verify_audit_chain()
        return result

    @app.delete("/api/audit", tags=["Audit & Compliance"])
    def api_delete_audit_blocked(request: Request, current_user: dict[str, Any] = Depends(get_current_user)):
        """Explicit WORM endpoint proving nobody (not even Admin) can delete Audit Logs."""
        audit = portal_db.record_security_audit(
            actor_username=current_user["username"],
            actor_role=current_user["role"],
            action="TAMPER_ATTEMPT_BLOCKED",
            target_type="audit_logs",
            target_id="DELETE /api/audit",
            site_id=current_user["site_scope"],
            ip_address=client_ip(request),
            details={"reason": "WORM_IMMUTABILITY_21CFR_PART11", "blocked": True},
        )
        sse_bus.publish({"type": "audit", "site_id": SITE_ALL, "data": audit})
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="WORM Immutability Enforcement (21 CFR Part 11): Audit logs cannot be modified or deleted by any role (including Admin). Attempt recorded.",
        )

    @app.get("/api/export/gdp.csv", tags=["Audit & Compliance"])
    def api_export_gdp_csv(
        request: Request,
        current_user: dict[str, Any] = Depends(require_roles(ROLE_QA, action_label="EXPORT_GDP_REPORT")),
    ):
        csv_bytes = portal_db.export_gdp_csv(site_scope=current_user["site_scope"])
        audit = portal_db.record_security_audit(
            actor_username=current_user["username"],
            actor_role=current_user["role"],
            action="GDP_CSV_EXPORTED",
            target_type="compliance_report",
            target_id="gdp_report.csv",
            site_id=current_user["site_scope"],
            ip_address=client_ip(request),
            details={"bytes": len(csv_bytes)},
        )
        sse_bus.publish({"type": "audit", "site_id": SITE_ALL, "data": audit})
        return Response(
            content=csv_bytes,
            media_type="text/csv; charset=utf-8",
            headers={"Content-Disposition": 'attachment; filename="coldchain_gdp_report.csv"'},
        )

    @app.get("/api/export/compliance.json", tags=["Audit & Compliance"])
    def api_export_compliance_json(
        request: Request,
        current_user: dict[str, Any] = Depends(require_roles(ROLE_QA, action_label="EXPORT_GDP_REPORT")),
    ):
        pkg = portal_db.export_compliance_json(site_scope=current_user["site_scope"])
        audit = portal_db.record_security_audit(
            actor_username=current_user["username"],
            actor_role=current_user["role"],
            action="GDP_JSON_EXPORTED",
            target_type="compliance_report",
            target_id="compliance_package.json",
            site_id=current_user["site_scope"],
            ip_address=client_ip(request),
            details={"checked_records": pkg["audit_chain_verification"]["checked_records"]},
        )
        sse_bus.publish({"type": "audit", "site_id": SITE_ALL, "data": audit})
        return JSONResponse(
            content=pkg,
            headers={"Content-Disposition": 'attachment; filename="coldchain_compliance_package.json"'},
        )

    @app.post("/api/backup", tags=["Backup & Cloud Admin"])
    def api_create_backup(
        request: Request,
        current_user: dict[str, Any] = Depends(require_roles(ROLE_ADMIN, action_label="CREATE_DB_BACKUP")),
    ):
        info = portal_db.create_backup_snapshot()
        audit = portal_db.record_security_audit(
            actor_username=current_user["username"],
            actor_role=current_user["role"],
            action="DATABASE_BACKUP_CREATED",
            target_type="backup",
            target_id=info["filename"],
            site_id=SITE_ALL,
            ip_address=client_ip(request),
            details=info,
        )
        sse_bus.publish({"type": "audit", "site_id": SITE_ALL, "data": audit})
        return {"backup": info, "audit": audit}

    @app.get("/api/backups", tags=["Backup & Cloud Admin"])
    def api_list_backups(current_user: dict[str, Any] = Depends(require_roles(ROLE_ADMIN, action_label="LIST_DB_BACKUPS"))):
        return {"backups": portal_db.list_backups()}

    @app.get("/api/backups/{filename}", tags=["Backup & Cloud Admin"])
    def api_download_backup(
        filename: str,
        current_user: dict[str, Any] = Depends(require_roles(ROLE_ADMIN, action_label="DOWNLOAD_DB_BACKUP")),
    ):
        if not BACKUP_FILENAME_RE.match(filename):
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid backup filename")
        target = (portal_db.backup_dir / filename).resolve()
        if target.parent != portal_db.backup_dir.resolve() or not target.is_file():
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Backup file not found")
        return FileResponse(path=str(target), filename=filename, media_type="application/gzip")

    # ------------------------------------------------------------------
    # RBAC User Management (Admin Only + Instant SSE Disconnect)
    # ------------------------------------------------------------------
    @app.get("/api/users", tags=["RBAC Admin"])
    def api_list_users(current_user: dict[str, Any] = Depends(require_roles(ROLE_ADMIN, action_label="LIST_USERS"))):
        with portal_db.read_session() as db:
            users = [u.to_public_dict() for u in db.scalars(select(User).order_by(User.id.asc()))]
        return {"users": users, "rbac_matrix": RBAC_PERMISSION_MATRIX}

    @app.post("/api/users", status_code=status.HTTP_201_CREATED, tags=["RBAC Admin"])
    def api_create_user(
        body: CreateUserRequest,
        request: Request,
        current_user: dict[str, Any] = Depends(require_roles(ROLE_ADMIN, action_label="CREATE_USER")),
    ):
        uname = body.username.strip().lower()
        if not USERNAME_RE.match(uname):
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Tên đăng nhập chỉ gồm chữ thường, số, dấu chấm/gạch dưới/gạch nối (3–32 ký tự).",
            )
        resolved_scope = body.site_scope if body.role == ROLE_OPERATOR else SITE_ALL
        if body.role == ROLE_OPERATOR and resolved_scope == SITE_ALL:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Least Privilege: Thủ kho (operator) phải gắn đúng 1 chi nhánh cụ thể (site-hcm hoặc site-hn).",
            )

        with portal_db.write_session() as db:
            existing = db.scalar(select(User).where(User.username == uname))
            if existing is not None:
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail=f"Tài khoản '{uname}' đã tồn tại trong hệ thống.",
                )
            new_user = User(
                username=uname,
                display_name=body.display_name.strip(),
                role=body.role,
                site_scope=resolved_scope,
                password_hash=hash_password(body.password),
                is_active=True,
                created_at=utc_now_ts(),
            )
            db.add(new_user)
            db.flush()
            audit = portal_db.append_audit_log(
                db,
                actor_username=current_user["username"],
                actor_role=current_user["role"],
                action="USER_CREATED",
                target_type="user",
                target_id=new_user.username,
                site_id=new_user.site_scope,
                ip_address=client_ip(request),
                details={
                    "user_id": new_user.id,
                    "display_name": new_user.display_name,
                    "role": new_user.role,
                    "site_scope": new_user.site_scope,
                },
            ).to_dict()
            user_dict = new_user.to_public_dict()

        sse_bus.publish({"type": "audit", "site_id": SITE_ALL, "data": audit})
        return {"user": user_dict, "audit": audit}

    @app.patch("/api/users/{user_id}", tags=["RBAC Admin"])
    def api_update_user(
        user_id: int,
        body: UpdateUserRequest,
        request: Request,
        current_user: dict[str, Any] = Depends(require_roles(ROLE_ADMIN, action_label="UPDATE_USER")),
    ):
        with portal_db.write_session() as db:
            target = db.get(User, user_id)
            if not target:
                raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="User not found")

            new_role = body.role if body.role is not None else target.role
            new_scope = body.site_scope if body.site_scope is not None else target.site_scope
            if new_role != ROLE_OPERATOR:
                new_scope = SITE_ALL
            elif new_scope == SITE_ALL:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="Least Privilege: Thủ kho (operator) phải gắn đúng 1 chi nhánh cụ thể (site-hcm hoặc site-hn).",
                )

            if target.role == ROLE_ADMIN and new_role != ROLE_ADMIN:
                if int(current_user["id"]) == user_id:
                    raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Không thể tự hạ quyền tài khoản Admin đang đăng nhập.")
                active_admins = int(
                    db.scalar(select(func.count(User.id)).where(User.role == ROLE_ADMIN, User.is_active.is_(True))) or 0
                )
                if active_admins <= 1:
                    raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Không thể hạ quyền Admin hoạt động cuối cùng.")

            changed_security = (new_role != target.role) or (new_scope != target.site_scope) or bool(body.new_password)
            if body.display_name is not None:
                target.display_name = body.display_name.strip()
            target.role = new_role
            target.site_scope = new_scope
            if body.new_password:
                target.password_hash = hash_password(body.new_password)

            audit = portal_db.append_audit_log(
                db,
                actor_username=current_user["username"],
                actor_role=current_user["role"],
                action="USER_UPDATED",
                target_type="user",
                target_id=target.username,
                site_id=target.site_scope,
                ip_address=client_ip(request),
                details={
                    "user_id": target.id,
                    "display_name": target.display_name,
                    "role": target.role,
                    "site_scope": target.site_scope,
                    "password_reset": bool(body.new_password),
                },
            ).to_dict()
            user_dict = target.to_public_dict()

        disconnected = sse_bus.disconnect_user(user_id) if changed_security else 0
        sse_bus.publish({"type": "audit", "site_id": SITE_ALL, "data": audit})
        return {"user": user_dict, "disconnected_sse_streams": disconnected, "audit": audit}

    @app.post("/api/users/{user_id}/toggle", tags=["RBAC Admin"])
    def api_toggle_user(
        user_id: int,
        request: Request,
        current_user: dict[str, Any] = Depends(require_roles(ROLE_ADMIN, action_label="TOGGLE_USER_STATUS")),
    ):
        if int(current_user["id"]) == user_id:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Admin cannot deactivate own active account")

        with portal_db.write_session() as db:
            target = db.get(User, user_id)
            if not target:
                raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="User not found")
            if target.role == ROLE_ADMIN and target.is_active:
                active_admins = int(
                    db.scalar(select(func.count(User.id)).where(User.role == ROLE_ADMIN, User.is_active.is_(True))) or 0
                )
                if active_admins <= 1:
                    raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Cannot deactivate the last active Admin")

            target.is_active = not target.is_active
            audit = portal_db.append_audit_log(
                db,
                actor_username=current_user["username"],
                actor_role=current_user["role"],
                action="USER_ACTIVATED" if target.is_active else "USER_DEACTIVATED",
                target_type="user",
                target_id=target.username,
                site_id=target.site_scope,
                ip_address=client_ip(request),
                details={"target_user_id": target.id, "is_active": target.is_active},
            ).to_dict()
            user_dict = target.to_public_dict()

        disconnected_streams = 0
        if not user_dict["is_active"]:
            disconnected_streams = sse_bus.disconnect_user(user_id)

        sse_bus.publish({"type": "audit", "site_id": SITE_ALL, "data": audit})
        return {"user": user_dict, "disconnected_sse_streams": disconnected_streams, "audit": audit}

    # ------------------------------------------------------------------
    # Cloud Ops & SOC Console (Admin Only, Strict Allowlist — ZERO Arbitrary Shell)
    # ------------------------------------------------------------------
    @app.get("/api/ops/ssh-bots", tags=["Cloud Ops & SOC"])
    def api_ops_ssh_bots(
        current_user: dict[str, Any] = Depends(require_roles(ROLE_ADMIN, action_label="SOC_SSH_BOT_LOGS")),
    ):
        return parse_ssh_auth_logs(ops_mgr.host_log_dir, max_recent=35)

    @app.get("/api/ops/status", tags=["Cloud Ops & SOC"])
    def api_ops_status(
        current_user: dict[str, Any] = Depends(require_roles(ROLE_ADMIN, action_label="CLOUD_OPS_STATUS")),
    ):
        return {
            "bridge": ops_mgr.get_bridge_status(),
            "live_feed": ops_mgr.get_live_feed_status(),
            "edge_host": ops_mgr.edge_host,
            "host_log_dir_available": ops_mgr.host_log_dir.is_dir(),
        }

    @app.post("/api/ops/live-feed/start", tags=["Cloud Ops & SOC"])
    def api_ops_live_feed_start(
        request: Request,
        interval_sec: float = Query(default=3.0, ge=1.5, le=30.0),
        current_user: dict[str, Any] = Depends(require_roles(ROLE_ADMIN, action_label="OPS_START_LIVE_FEED")),
    ):
        try:
            res = ops_mgr.start_live_feed(interval_sec=interval_sec)
        except Exception as exc:
            raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=str(exc))
        audit = portal_db.record_security_audit(
            actor_username=current_user["username"],
            actor_role=current_user["role"],
            action="OPS_LIVE_FEED_STARTED",
            target_type="mqtt_edge",
            target_id="live_sensor_feed",
            site_id=SITE_ALL,
            ip_address=client_ip(request),
            details={"interval_sec": res.get("interval_sec"), "devices": res.get("devices")},
        )
        sse_bus.publish({"type": "audit", "site_id": SITE_ALL, "data": audit})
        return {**res, "audit": audit}

    @app.post("/api/ops/live-feed/stop", tags=["Cloud Ops & SOC"])
    def api_ops_live_feed_stop(
        request: Request,
        current_user: dict[str, Any] = Depends(require_roles(ROLE_ADMIN, action_label="OPS_STOP_LIVE_FEED")),
    ):
        res = ops_mgr.stop_live_feed()
        audit = portal_db.record_security_audit(
            actor_username=current_user["username"],
            actor_role=current_user["role"],
            action="OPS_LIVE_FEED_STOPPED",
            target_type="mqtt_edge",
            target_id="live_sensor_feed",
            site_id=SITE_ALL,
            ip_address=client_ip(request),
            details={"stopped": res.get("stopped"), "messages_sent": res.get("messages_sent")},
        )
        sse_bus.publish({"type": "audit", "site_id": SITE_ALL, "data": audit})
        return {**res, "audit": audit}

    @app.post("/api/ops/bridge/start", tags=["Cloud Ops & SOC"])
    def api_ops_bridge_start(
        request: Request,
        current_user: dict[str, Any] = Depends(require_roles(ROLE_ADMIN, action_label="OPS_START_BRIDGE")),
    ):
        try:
            res = ops_mgr.start_bridge()
        except Exception as exc:
            raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=str(exc))
        audit = portal_db.record_security_audit(
            actor_username=current_user["username"],
            actor_role=current_user["role"],
            action="OPS_BRIDGE_STARTED",
            target_type="service",
            target_id="bridge.py",
            site_id=SITE_ALL,
            ip_address=client_ip(request),
            details={"pid": res.get("pid"), "running": res.get("running")},
        )
        sse_bus.publish({"type": "audit", "site_id": SITE_ALL, "data": audit})
        return {**res, "audit": audit}

    @app.post("/api/ops/bridge/stop", tags=["Cloud Ops & SOC"])
    def api_ops_bridge_stop(
        request: Request,
        current_user: dict[str, Any] = Depends(require_roles(ROLE_ADMIN, action_label="OPS_STOP_BRIDGE")),
    ):
        res = ops_mgr.stop_bridge()
        audit = portal_db.record_security_audit(
            actor_username=current_user["username"],
            actor_role=current_user["role"],
            action="OPS_BRIDGE_STOPPED",
            target_type="service",
            target_id="bridge.py",
            site_id=SITE_ALL,
            ip_address=client_ip(request),
            details={"stopped": res.get("stopped")},
        )
        sse_bus.publish({"type": "audit", "site_id": SITE_ALL, "data": audit})
        return {**res, "audit": audit}

    @app.post("/api/ops/run", tags=["Cloud Ops & SOC"])
    def api_ops_run_script(
        body: OpsRunScriptRequest,
        request: Request,
        current_user: dict[str, Any] = Depends(require_roles(ROLE_ADMIN, action_label="OPS_RUN_SCRIPT")),
    ):
        try:
            res = ops_mgr.run_allowlisted_script(body.script)
        except RuntimeError as exc:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc))
        except Exception as exc:
            raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=str(exc))

        audit = portal_db.record_security_audit(
            actor_username=current_user["username"],
            actor_role=current_user["role"],
            action="OPS_SCRIPT_EXECUTED",
            target_type="allowlisted_script",
            target_id=body.script,
            site_id=SITE_ALL,
            ip_address=client_ip(request),
            details={"exit_code": res["exit_code"], "elapsed_ms": res["elapsed_ms"]},
        )
        sse_bus.publish({"type": "audit", "site_id": SITE_ALL, "data": audit})
        return {**res, "audit": audit}

    @app.post("/api/ops/mqtt-trigger", tags=["Cloud Ops & SOC"])
    def api_ops_mqtt_trigger(
        body: OpsMqttTriggerRequest,
        request: Request,
        current_user: dict[str, Any] = Depends(require_roles(ROLE_ADMIN, action_label="OPS_MQTT_TRIGGER")),
    ):
        try:
            res = ops_mgr.trigger_live_mqtt_scenario(body.scenario)
        except Exception as exc:
            raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail=f"MQTTS TLSv1.3 publish error: {exc}")

        audit = portal_db.record_security_audit(
            actor_username=current_user["username"],
            actor_role=current_user["role"],
            action="OPS_MQTT_LIVE_TRIGGER",
            target_type="mqtt_edge",
            target_id=body.scenario,
            site_id=SITE_ALL,
            ip_address=client_ip(request),
            details={"elapsed_ms": res["elapsed_ms"], "bridge_running": res["bridge_running"]},
        )
        sse_bus.publish({"type": "audit", "site_id": SITE_ALL, "data": audit})
        return {**res, "audit": audit}

    # ------------------------------------------------------------------
    # Offline Demo Injector (only active when --demo-mode is enabled)
    # ------------------------------------------------------------------
    if is_demo:
        @app.post("/api/demo/inject", tags=["Demo"])
        def api_demo_inject(
            body: DemoInjectRequest,
            current_user: dict[str, Any] = Depends(require_roles(ROLE_ADMIN, ROLE_OPERATOR, action_label="DEMO_INJECT")),
        ):
            if body.event_kind == "temp":
                res = kafka_worker.process_temperature_event(
                    {"device_id": body.device_id, "temp": body.temp, "seq": int(time.time()) % 100000, "ts": utc_now_ts()},
                    kafka_partition=0,
                    kafka_offset=-1,
                )
                return {"ok": True, "result": res}
            if body.event_kind == "lwt_offline":
                res = kafka_worker.process_status_event(
                    {"device_id": body.device_id, "status": "OFFLINE", "reason": "unexpected_disconnect_lwt", "ts": utc_now_ts()}
                )
                return {"ok": True, "result": res}
            if body.event_kind == "dlq":
                res = kafka_worker.process_dlq_event(
                    {"device_id": body.device_id, "error_reason": "invalid_json:JSONDecodeError", "raw_payload": "{corrupt_sensor"}
                )
                return {"ok": True, "result": res}
            snap = health_poller.set_demo_node_state(body.node_name, body.node_up)
            sse_bus.publish({"type": "ha_status", "site_id": SITE_ALL, "data": snap})
            return {"ok": True, "ha_status": snap}

    # ------------------------------------------------------------------
    # Serve React SPA (built into portal_ui/dist) — MUST be registered last
    # ------------------------------------------------------------------
    dist_path = Path(static_dir) if static_dir else (Path(__file__).resolve().parent.parent / "portal_ui" / "dist")
    if dist_path.is_dir():
        assets_dir = dist_path / "assets"
        if assets_dir.is_dir():
            app.mount("/assets", StaticFiles(directory=str(assets_dir)), name="portal-assets")

        index_html = dist_path / "index.html"

        @app.get("/", include_in_schema=False)
        def serve_root():
            return FileResponse(str(index_html))

        @app.get("/{full_path:path}", include_in_schema=False)
        def serve_spa_fallback(full_path: str):
            if full_path.startswith("api/") or full_path in ("docs", "redoc", "openapi.json"):
                raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Not found")
            candidate = (dist_path / full_path).resolve()
            if candidate.is_file() and str(candidate).startswith(str(dist_path.resolve())):
                return FileResponse(str(candidate))
            return FileResponse(str(index_html))

    return app
