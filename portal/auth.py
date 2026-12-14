"""Authentication, Least-Privilege RBAC, Site-Scope Enforcement, CSRF & Rate Limiting."""

from __future__ import annotations

import base64
from collections import deque
import hashlib
import hmac
import json
import os
import secrets
import threading
import time
from typing import Any
from urllib.parse import urlparse

from fastapi import Depends, HTTPException, Request, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer, OAuth2PasswordBearer

from portal import ROLE_ADMIN, ROLE_OPERATOR, ROLE_QA, SITE_ALL
from portal.database import PortalDatabase, User

SESSION_COOKIE_NAME = "coldchain_session"
TOKEN_TTL_SECONDS = int(os.getenv("PORTAL_TOKEN_TTL_SECONDS", str(8 * 3600)))
MAX_RATE_LIMIT_KEYS = 2000
RATE_LIMIT_MAX_ATTEMPTS = 10
RATE_LIMIT_WINDOW_SECONDS = 300

oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/api/auth/token", auto_error=False)
http_bearer = HTTPBearer(auto_error=False)


def _b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _b64url_decode(data: str) -> bytes:
    padding = "=" * (-len(data) % 4)
    return base64.urlsafe_b64decode(data + padding)


def client_ip(request: Request) -> str:
    """Use direct socket client IP (do NOT trust spoofable X-Forwarded-For on direct :8090)."""
    return request.client.host if request.client and request.client.host else "unknown"


class AuthManager:
    """Stateless HMAC-SHA256 JWT-style token manager with JTI revocation & bounded login rate-limiter."""

    def __init__(self, secret_key: str | None = None, cookie_secure: bool = False):
        self.secret_key = (secret_key or os.getenv("PORTAL_SECRET_KEY") or "").strip()
        if not self.secret_key:
            self.secret_key = secrets.token_hex(32)
            self.ephemeral_secret = True
        else:
            self.ephemeral_secret = False
        self.cookie_secure = cookie_secure
        self._lock = threading.Lock()
        self._revoked_jti: dict[str, float] = {}  # jti -> exp_ts
        self._failed_logins: dict[tuple[str, str], deque[float]] = {}

    def issue_token(self, user: User) -> tuple[str, dict[str, Any]]:
        now = int(time.time())
        exp = now + TOKEN_TTL_SECONDS
        jti = secrets.token_urlsafe(16)
        header = {"alg": "HS256", "typ": "JWT"}
        payload = {
            "sub": user.username,
            "uid": user.id,
            "role": user.role,
            "site_scope": user.site_scope,
            "jti": jti,
            "iat": now,
            "exp": exp,
        }
        h_b64 = _b64url_encode(json.dumps(header, separators=(",", ":")).encode("utf-8"))
        p_b64 = _b64url_encode(json.dumps(payload, separators=(",", ":")).encode("utf-8"))
        signing_input = f"{h_b64}.{p_b64}".encode("ascii")
        sig = hmac.new(self.secret_key.encode("utf-8"), signing_input, hashlib.sha256).digest()
        token = f"{h_b64}.{p_b64}.{_b64url_encode(sig)}"
        return token, payload

    def verify_token(self, token: str) -> dict[str, Any] | None:
        try:
            parts = token.split(".")
            if len(parts) != 3:
                return None
            h_b64, p_b64, s_b64 = parts
            signing_input = f"{h_b64}.{p_b64}".encode("ascii")
            expected_sig = hmac.new(self.secret_key.encode("utf-8"), signing_input, hashlib.sha256).digest()
            actual_sig = _b64url_decode(s_b64)
            if not hmac.compare_digest(expected_sig, actual_sig):
                return None
            payload = json.loads(_b64url_decode(p_b64).decode("utf-8"))
            now = time.time()
            if float(payload.get("exp", 0)) < now:
                return None
            jti = str(payload.get("jti", ""))
            with self._lock:
                self._prune_revoked_locked(now)
                if jti and jti in self._revoked_jti:
                    return None
            return payload
        except Exception:
            return None

    def revoke_token(self, payload: dict[str, Any]) -> None:
        jti = str(payload.get("jti", ""))
        exp = float(payload.get("exp", time.time() + TOKEN_TTL_SECONDS))
        if not jti:
            return
        with self._lock:
            self._prune_revoked_locked(time.time())
            self._revoked_jti[jti] = exp

    def _prune_revoked_locked(self, now: float) -> None:
        expired = [k for k, exp_ts in self._revoked_jti.items() if exp_ts <= now]
        for k in expired:
            del self._revoked_jti[k]

    def check_rate_limit(self, ip: str, username: str) -> bool:
        """Return True if login attempt is allowed, False if locked out."""
        now = time.time()
        key = (ip, username.lower())
        with self._lock:
            q = self._failed_logins.get(key)
            if q is None:
                return True
            while q and now - q[0] > RATE_LIMIT_WINDOW_SECONDS:
                q.popleft()
            if not q:
                del self._failed_logins[key]
                return True
            return len(q) < RATE_LIMIT_MAX_ATTEMPTS

    def record_failed_login(self, ip: str, username: str) -> None:
        now = time.time()
        key = (ip, username.lower())
        with self._lock:
            if len(self._failed_logins) >= MAX_RATE_LIMIT_KEYS and key not in self._failed_logins:
                # Evict oldest key to keep memory bounded
                oldest_key = next(iter(self._failed_logins))
                del self._failed_logins[oldest_key]
            q = self._failed_logins.setdefault(key, deque())
            while q and now - q[0] > RATE_LIMIT_WINDOW_SECONDS:
                q.popleft()
            q.append(now)

    def clear_failed_logins(self, ip: str, username: str) -> None:
        key = (ip, username.lower())
        with self._lock:
            self._failed_logins.pop(key, None)


def check_csrf_same_origin(request: Request, used_cookie: bool) -> None:
    """Reject cross-origin state-changing requests authenticated via Cookie."""
    if not used_cookie or request.method in ("GET", "HEAD", "OPTIONS"):
        return
    origin = request.headers.get("origin")
    if not origin:
        return
    parsed_origin = urlparse(origin)
    host_header = request.headers.get("host", "")
    if parsed_origin.netloc and host_header and parsed_origin.netloc.lower() != host_header.lower():
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="CSRF blocked: Origin header does not match Host.",
        )


def build_auth_dependencies(portal_db: PortalDatabase, auth_mgr: AuthManager):
    """Factory returning FastAPI dependencies bound to portal_db and auth_mgr."""

    def get_current_user(
        request: Request,
        oauth_token: str | None = Depends(oauth2_scheme),
        bearer_creds: HTTPAuthorizationCredentials | None = Depends(http_bearer),
    ) -> dict[str, Any]:
        token = None
        used_cookie = False
        if bearer_creds and bearer_creds.credentials:
            token = bearer_creds.credentials
        elif oauth_token:
            token = oauth_token
        else:
            cookie_tok = request.cookies.get(SESSION_COOKIE_NAME)
            if cookie_tok:
                token = cookie_tok
                used_cookie = True

        if not token:
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Authentication required")

        check_csrf_same_origin(request, used_cookie)

        payload = auth_mgr.verify_token(token)
        if not payload:
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid or expired session token")

        with portal_db.read_session() as db:
            user = db.get(User, int(payload["uid"]))
            if not user or not user.is_active:
                raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="User account is inactive or revoked")
            user_ctx = user.to_public_dict()
            user_ctx["_token_payload"] = payload
            return user_ctx

    def require_roles(*allowed_roles: str, action_label: str = "RESTRICTED_ACTION"):
        def _checker(request: Request, current_user: dict[str, Any] = Depends(get_current_user)) -> dict[str, Any]:
            if current_user["role"] not in allowed_roles:
                portal_db.record_security_audit(
                    actor_username=current_user["username"],
                    actor_role=current_user["role"],
                    action="ACCESS_DENIED",
                    target_type="endpoint",
                    target_id=f"{request.method} {request.url.path}",
                    site_id=current_user["site_scope"],
                    ip_address=client_ip(request),
                    details={
                        "reason": "ROLE_NOT_ALLOWED_LEAST_PRIVILEGE",
                        "attempted_action": action_label,
                        "allowed_roles": list(allowed_roles),
                        "actual_role": current_user["role"],
                    },
                )
                raise HTTPException(
                    status_code=status.HTTP_403_FORBIDDEN,
                    detail=(
                        f"Least Privilege Violation: role '{current_user['role']}' is not allowed to perform "
                        f"'{action_label}' (allowed: {', '.join(allowed_roles)})."
                    ),
                )
            return current_user

        return _checker

    def enforce_site_scope(
        request: Request,
        current_user: dict[str, Any],
        target_site: str,
        target_id: str = "",
        action_label: str = "SITE_SCOPED_ACCESS",
    ) -> None:
        scope = current_user["site_scope"]
        if scope == SITE_ALL:
            return
        if target_site != scope:
            portal_db.record_security_audit(
                actor_username=current_user["username"],
                actor_role=current_user["role"],
                action="ACCESS_DENIED",
                target_type="site_scope",
                target_id=target_id or target_site,
                site_id=target_site,
                ip_address=client_ip(request),
                details={
                    "reason": "CROSS_SITE_SCOPE_VIOLATION",
                    "attempted_action": action_label,
                    "user_scope": scope,
                    "target_site": target_site,
                    "path": request.url.path,
                },
            )
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"Scope Isolation Violation: account scoped to '{scope}' cannot access '{target_site}'.",
            )

    return get_current_user, require_roles, enforce_site_scope


RBAC_PERMISSION_MATRIX = [
    {
        "capability": "Xem Dashboard & Biểu đồ nhiệt độ",
        "operator": "Chỉ chi nhánh được gán (HCM hoặc HN)",
        "qa": "Toàn hệ thống (HCM + HN)",
        "admin": "Toàn hệ thống + Cloud HA Status",
    },
    {
        "capability": "Xác nhận (Ack) & Cách ly lô hàng (Quarantine)",
        "operator": "ĐƯỢC PHÉP (đúng chi nhánh)",
        "qa": "Chỉ xem (SoD)",
        "admin": "CẤM (HTTP 403 — SoD)",
    },
    {
        "capability": "Phê duyệt QA (Release / Reject) & Đóng CAPA",
        "operator": "CẤM (HTTP 403)",
        "qa": "ĐỘC QUYỀN (SoD)",
        "admin": "CẤM (HTTP 403 — SoD)",
    },
    {
        "capability": "Bật / Tắt chế độ Bảo trì (Maintenance Mode)",
        "operator": "CẤM (HTTP 403)",
        "qa": "CẤM (HTTP 403)",
        "admin": "ĐƯỢC PHÉP",
    },
    {
        "capability": "Xem Immutable Audit Trail & Verify SHA-256",
        "operator": "CẤM (HTTP 403)",
        "qa": "ĐƯỢC PHÉP (Read-Only)",
        "admin": "ĐƯỢC PHÉP (Read-Only)",
    },
    {
        "capability": "Export Báo cáo Tuân thủ GDP (CSV / JSON)",
        "operator": "CẤM (HTTP 403)",
        "qa": "ĐỘC QUYỀN (Strict SoD)",
        "admin": "CẤM (HTTP 403 — Strict SoD)",
    },
    {
        "capability": "Tạo & Tải PostgreSQL Backup Snapshot",
        "operator": "CẤM (HTTP 403)",
        "qa": "CẤM (HTTP 403 — Strict SoD)",
        "admin": "ĐỘC QUYỀN",
    },
    {
        "capability": "Quản trị Tài khoản (Khóa/Mở & Ngắt SSE tức thì)",
        "operator": "CẤM (HTTP 403)",
        "qa": "CẤM (HTTP 403)",
        "admin": "ĐƯỢC PHÉP (Cấm tự khóa)",
    },
    {
        "capability": "Cloud Ops & SOC (Xem SSH Bot Log, chạy EXP-9, Bridge, MQTTS Test)",
        "operator": "CẤM (HTTP 403)",
        "qa": "CẤM (HTTP 403)",
        "admin": "ĐỘC QUYỀN (Allowlist-only + Ghi Audit)",
    },
    {
        "capability": "Sửa / Xóa Telemetry lịch sử & Audit Log",
        "operator": "CẤM (403 + WORM Trigger)",
        "qa": "CẤM (403 + WORM Trigger)",
        "admin": "CẤM TUYỆT ĐỐI (403 + PG WORM Trigger)",
    },
]
