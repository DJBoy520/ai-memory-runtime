"""FastAPI application factory for the AMR admin console.

The console is a sidecar: it serves the React SPA and translates browser
requests into admin UDS JSON-RPC calls.  It never opens the daemon SQLite
database and never exposes daemon credentials, private keys or password
hashes.
"""
from __future__ import annotations

import asyncio
import dataclasses
import inspect
import logging
import os
import threading
from pathlib import Path
from typing import Any, Callable, Mapping, Optional

from fastapi import Body, Depends, FastAPI, HTTPException, Query, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse, PlainTextResponse
from pydantic import BaseModel, Field

from src.admin.rpc import AdminClient, AdminRPCError
from src.agent_access.registry_store import (
    RegistryError,
    TEMPLATES,
    TOOL_CATALOG,
    create_agent,
    delete_agent,
    export_registry,
    import_registry,
    list_agents,
    rotate_token,
    update_agent,
)

from .access import client_ip, is_ip_allowed, resolve_client_ip
from .auth import (
    LoginRateLimiter,
    Session,
    SessionStore,
    clear_session_cookie,
    cookie_secure,
    get_session_from_request,
    require_csrf,
    require_session,
    set_session_cookie,
)
from .settings import (
    AccessSettings,
    AdminSettings,
    CertificateValidationError,
    TLSSettings,
    certificate_info_from_file,
    hash_password,
    load_settings,
    validate_certificate_material,
    verify_password,
    write_tls_material,
)

__all__ = ["ADMIN_ACTOR", "create_app", "SECURITY_HEADERS"]

ADMIN_ACTOR = "admin"

CSP = (
    "default-src 'self'; img-src 'self' data:; style-src 'self' 'unsafe-inline'; "
    "script-src 'self'; connect-src 'self'"
)

SECURITY_HEADERS = {
    "Content-Security-Policy": CSP,
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
    "Referrer-Policy": "no-referrer",
}

# Generic admin RPC method names used only when a test double exposes a
# generic ``call`` method instead of the typed AdminClient helpers.
_RPC_METHODS = {
    "overview": "admin.overview",
    "projects": "admin.projects",
    "list_memories": "admin.memories.list",
    "get_memory": "admin.memories.get",
    "update_memory": "admin.memories.update",
    "update_memory_status": "admin.memories.status",
    "delete_memory": "admin.memories.delete",
    "list_candidates": "admin.candidates.list",
    "approve_candidate": "admin.candidates.approve",
    "reject_candidate": "admin.candidates.reject",
    "outbox_summary": "admin.outbox.summary",
    "dead_letters": "outbox.list_dead_letters",
    "replay": "outbox.replay",
    "list_sessions": "admin.sessions.list",
    "get_session": "admin.sessions.get",
    "audit": "admin.audit.list",
    "system_info": "admin.system.info",
    "get_config": "admin.config.get",
    "update_config": "admin.config.update",
    "record_audit": "admin.audit.record",
    "collections": "admin.collections",
    "snapshot": "admin.snapshot",
    "load": "admin.load",
    "unload": "admin.unload",
}


# ---------------------------------------------------------------------------
# Request models
# ---------------------------------------------------------------------------


class LoginRequest(BaseModel):
    password: str = Field(default="")


class MemoryUpdateRequest(BaseModel):
    content: str
    expected_version: int
    change_reason: str


class MemoryStatusRequest(BaseModel):
    status: str
    superseded_by: Optional[str] = None


class MemoryDeleteRequest(BaseModel):
    reason: str


class CandidateApproveRequest(BaseModel):
    project_id: str
    evidence_digest: str
    expected_version: Optional[int] = None
    change_reason: Optional[str] = None


class CandidateRejectRequest(BaseModel):
    project_id: str
    reason: str


class ReplayRequest(BaseModel):
    task_ids: Optional[list[int]] = None


class TLSRequest(BaseModel):
    cert_pem: str
    key_pem: str
    client_ca_pem: Optional[str] = None
    require_client_cert: bool = False


class AccessUpdateRequest(BaseModel):
    allow_cidrs: list[str]
    deny_cidrs: list[str] = Field(default_factory=list)
    trusted_proxies: list[str] = Field(default_factory=list)
    confirm_lockout: bool = False


class PasswordChangeRequest(BaseModel):
    current_password: str
    new_password: str


class AgentCreateRequest(BaseModel):
    agent_id: str
    display_name: Optional[str] = None
    tools: list[str]
    enabled: bool = True
    token: Optional[str] = None


class AgentUpdateRequest(BaseModel):
    display_name: Optional[str] = None
    tools: Optional[list[str]] = None
    enabled: Optional[bool] = None
    token: Optional[str] = None


class ConfigUpdateRequest(BaseModel):
    expected_version: Optional[int] = None
    updates: dict[str, Any]


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _get_settings(request: Request) -> AdminSettings:
    settings = getattr(request.app.state, "admin_settings", None)
    if settings is None:  # pragma: no cover - app factory always sets it
        raise HTTPException(status_code=500, detail="admin settings unavailable")
    return settings


def _rpc_client(request: Request) -> Any:
    override = getattr(request.app.state, "rpc_client", None)
    if override is not None:
        return override
    factory = getattr(request.app.state, "rpc_client_factory", None)
    if factory is None:
        return AdminClient()
    if inspect.isclass(factory) or inspect.isfunction(factory) or inspect.ismethod(factory):
        return factory()
    # A ready-made fake/mock instance is accepted as-is, even if it happens to
    # be callable; a zero-argument factory has none of the RPC helper names.
    if not callable(factory) or any(
        hasattr(factory, name) for name in ("overview", "system_info", "call")
    ):
        return factory
    return factory()


async def _rpc(request: Request, method_name: str, params: Optional[Mapping[str, Any]] = None) -> Any:
    """Invoke one typed AdminClient helper (or a generic ``call`` fallback)."""
    params = dict(params or {})
    try:
        client = _rpc_client(request)
        method = getattr(client, method_name, None)
        if method is not None:
            result = method(**params)
        else:
            generic = getattr(client, "call", None)
            if generic is None:
                raise HTTPException(status_code=502, detail="admin service unavailable")
            rpc_method = _RPC_METHODS.get(method_name)
            if rpc_method is None:
                raise HTTPException(status_code=502, detail="admin service unavailable")
            generic_params = params
            if method_name == "snapshot":
                # AdminClient.snapshot maps collection_name -> collection.
                generic_params = {"collection": params.get("collection_name")}
            result = generic(rpc_method, generic_params)
        if inspect.isawaitable(result):
            result = await result
        return result
    except HTTPException:
        raise
    except AdminRPCError:
        raise
    except Exception as exc:
        # Any transport/protocol/credential failure from the admin UDS is an
        # upstream outage from the browser's point of view.  The exception text
        # may contain socket paths or credentials and is never forwarded.
        raise HTTPException(status_code=502, detail="admin service unavailable") from exc


def _map_rpc_error(exc: AdminRPCError) -> int:
    code = exc.code
    if isinstance(code, str):
        text = code.strip()
        if text.lstrip("-").isdigit():
            code = int(text)
    if isinstance(code, str):
        upper = code.upper()
        if "NOT_FOUND" in upper:
            return 404
        if "VERSION_CONFLICT" in upper or "CONFLICT" in upper:
            return 409
        if "INVALID" in upper:
            return 400
        if "MODEL_LOADING" in upper:
            return 409
        return 502
    if isinstance(code, bool) or not isinstance(code, int):
        return 502
    if code == -32005:
        return 404
    if code == -32002:
        return 409
    if code == -32602:
        return 400
    if code == -32003:
        return 409
    if code == -32006:
        return 409
    return 502


def _is_api_path(path: str) -> bool:
    return path == "/api" or path.startswith("/api/")


def _resolve_web_dist(explicit: Optional[Path]) -> Path:
    if explicit is not None:
        return Path(explicit)
    env_value = os.environ.get("AMR_ADMIN_WEB_DIST")
    if env_value:
        return Path(env_value)
    return Path(__file__).resolve().parents[3] / "web" / "dist"


def _apply_security_headers(response: Any, path: str) -> None:
    for name, value in SECURITY_HEADERS.items():
        response.headers[name] = value
    if _is_api_path(path):
        response.headers["Cache-Control"] = "no-store"


def _access_denied(path: str) -> Any:
    if _is_api_path(path):
        return JSONResponse({"detail": "forbidden"}, status_code=403)
    return PlainTextResponse("Forbidden", status_code=403)


# ---------------------------------------------------------------------------
# App factory
# ---------------------------------------------------------------------------


def create_app(
    settings: Optional[AdminSettings] = None,
    rpc_client_factory: Optional[Callable[[], Any]] = None,
    *,
    dist_dir: Optional[Path] = None,
) -> FastAPI:
    """Build the admin console application.

    Args:
        settings: pre-loaded settings (tests pass an isolated data dir).
        rpc_client_factory: zero-argument factory returning an object with the
            ``AdminClient`` helper methods (or a ``call`` method).  Tests pass
            a fake so no daemon or network is involved.
        dist_dir: override for the React ``dist`` directory.
    """
    if isinstance(settings, Mapping):
        settings = AdminSettings.from_dict(settings)
    admin_settings = settings if settings is not None else load_settings()

    app = FastAPI(
        title="AMR Admin Console",
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
    )
    app.state.admin_settings = admin_settings
    app.state.session_store = SessionStore()
    app.state.login_limiter = LoginRateLimiter()
    app.state.rpc_client_factory = rpc_client_factory
    app.state.rpc_client = None
    app.state.settings_lock = threading.RLock()
    app.state.web_dist = _resolve_web_dist(dist_dir)

    # ----- access control (runs before any route/auth dependency) -----
    @app.middleware("http")
    async def access_control_middleware(request: Request, call_next: Any) -> Any:
        if request.url.path not in ("/healthz", "/healthz/"):
            current = _get_settings(request)
            ip = client_ip(request)
            if not is_ip_allowed(
                ip, current.access.allow_cidrs, current.access.deny_cidrs
            ):
                return _access_denied(request.url.path)
        return await call_next(request)

    # Added second => outermost, so 403 responses also get security headers.
    @app.middleware("http")
    async def security_headers_middleware(request: Request, call_next: Any) -> Any:
        response = await call_next(request)
        _apply_security_headers(response, request.url.path)
        return response

    # ----- exception mapping -------------------------------------------------
    @app.exception_handler(AdminRPCError)
    async def admin_rpc_error_handler(request: Request, exc: AdminRPCError) -> JSONResponse:
        status_code = _map_rpc_error(exc)
        detail = {
            400: "invalid request",
            404: "not found",
            409: "version conflict",
            502: "admin service unavailable",
        }.get(status_code, "admin service unavailable")
        payload: dict[str, Any] = {"detail": detail}
        if status_code == 409 and isinstance(exc.data, Mapping):
            current_version = exc.data.get("current_version")
            if isinstance(current_version, int) and not isinstance(current_version, bool):
                payload["current_version"] = current_version
        return JSONResponse(payload, status_code=status_code)

    @app.exception_handler(RequestValidationError)
    async def validation_error_handler(
        request: Request, exc: RequestValidationError
    ) -> JSONResponse:
        # Never echo request bodies: password-change validation errors must not
        # copy the current password into the response.
        return JSONResponse({"detail": "invalid request"}, status_code=422)

    # ----- health ------------------------------------------------------------
    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    # ----- auth --------------------------------------------------------------
    @app.post("/api/auth/login")
    async def login(
        payload: LoginRequest, request: Request, response: Response
    ) -> dict[str, str]:
        current = _get_settings(request)
        ip = client_ip(request)
        limiter: LoginRateLimiter = request.app.state.login_limiter
        if limiter.is_limited(ip):
            retry_after = limiter.retry_after(ip)
            raise HTTPException(
                status_code=429,
                detail="too many failed login attempts",
                headers={"Retry-After": str(retry_after)},
            )
        if not current.auth.password_hash:
            raise HTTPException(status_code=503, detail="admin password is not configured")
        if not verify_password(payload.password, current.auth.password_hash):
            limiter.record_failure(ip)
            raise HTTPException(status_code=401, detail="invalid password")
        limiter.reset(ip)
        store: SessionStore = request.app.state.session_store
        session = store.create(current.auth.session_ttl_seconds, client_ip=ip)
        set_session_cookie(
            response,
            session.token,
            secure=cookie_secure(request, current),
            max_age=current.auth.session_ttl_seconds,
        )
        return {"csrf_token": session.csrf_token}

    @app.post("/api/auth/logout")
    async def logout(
        request: Request,
        response: Response,
        session: Session = Depends(require_csrf),
    ) -> dict[str, bool]:
        current = _get_settings(request)
        store: SessionStore = request.app.state.session_store
        store.revoke(session.token)
        clear_session_cookie(response, secure=cookie_secure(request, current))
        return {"ok": True}

    @app.get("/api/auth/me")
    async def me(request: Request) -> dict[str, Any]:
        session = get_session_from_request(request)
        if session is None:
            return {"authenticated": False, "csrf_token": None}
        return {"authenticated": True, "csrf_token": session.csrf_token}

    # ----- read endpoints ----------------------------------------------------
    @app.get("/api/overview")
    async def overview(
        request: Request, _: Session = Depends(require_session)
    ) -> Any:
        result = await _rpc(request, "overview")
        folder = os.environ.get("AMR_BACKUP_STATUS_DIR")
        if folder:
            from src.backup import status
            return {**result, "backup": await asyncio.to_thread(status, Path(folder))}
        return result

    @app.get("/api/projects")
    async def projects(
        request: Request, _: Session = Depends(require_session)
    ) -> Any:
        return await _rpc(request, "projects")

    @app.get("/api/memories")
    async def memories(
        request: Request,
        q: Optional[str] = Query(default=None, max_length=200),
        project_id: Optional[str] = Query(default=None, max_length=200),
        type: Optional[str] = Query(default=None, max_length=64),
        status: Optional[str] = Query(default=None, max_length=64),
        limit: int = Query(default=20, ge=1, le=100),
        offset: int = Query(default=0, ge=0),
        _: Session = Depends(require_session),
    ) -> Any:
        params = {
            "q": q,
            "project_id": project_id,
            "type": type,
            "status": status,
            "limit": limit,
            "offset": offset,
        }
        return await _rpc(
            request, "list_memories", {k: v for k, v in params.items() if v is not None}
        )

    @app.get("/api/memories/{memory_id}")
    async def memory_detail(
        memory_id: str, request: Request, _: Session = Depends(require_session)
    ) -> Any:
        return await _rpc(request, "get_memory", {"memory_id": memory_id})

    @app.get("/api/candidates")
    async def candidates(
        request: Request,
        project_id: str = Query(..., min_length=1, max_length=200),
        limit: int = Query(default=20, ge=1, le=100),
        _: Session = Depends(require_session),
    ) -> Any:
        return await _rpc(
            request, "list_candidates", {"project_id": project_id, "limit": limit}
        )

    @app.get("/api/outbox")
    async def outbox(
        request: Request, _: Session = Depends(require_session)
    ) -> Any:
        return await _rpc(request, "outbox_summary")

    @app.get("/api/outbox/dead-letters")
    async def outbox_dead_letters(
        request: Request,
        limit: int = Query(default=50, ge=1, le=100),
        _: Session = Depends(require_session),
    ) -> Any:
        return await _rpc(request, "dead_letters", {"limit": limit})

    @app.get("/api/sessions")
    async def sessions(
        request: Request,
        project_id: Optional[str] = Query(default=None, max_length=200),
        agent: Optional[str] = Query(default=None, max_length=200),
        limit: int = Query(default=20, ge=1, le=100),
        offset: int = Query(default=0, ge=0),
        _: Session = Depends(require_session),
    ) -> Any:
        params = {
            "project_id": project_id,
            "agent": agent,
            "limit": limit,
            "offset": offset,
        }
        return await _rpc(
            request, "list_sessions", {k: v for k, v in params.items() if v is not None}
        )

    @app.get("/api/sessions/{session_id}")
    async def session_detail(
        session_id: str, request: Request, _: Session = Depends(require_session)
    ) -> Any:
        return await _rpc(request, "get_session", {"session_id": session_id})

    @app.get("/api/audit")
    async def audit(
        request: Request,
        limit: int = Query(default=50, ge=1, le=100),
        memory_id: Optional[str] = Query(default=None, max_length=200),
        _: Session = Depends(require_session),
    ) -> Any:
        params = {"limit": limit, "memory_id": memory_id}
        return await _rpc(
            request, "audit", {k: v for k, v in params.items() if v is not None}
        )

    @app.get("/api/system")
    async def system(
        request: Request, _: Session = Depends(require_session)
    ) -> Any:
        return await _rpc(request, "system_info")

    @app.get("/api/collections")
    async def collections(
        request: Request, _: Session = Depends(require_session)
    ) -> Any:
        return await _rpc(request, "collections")

    # ----- write endpoints (session + CSRF) --------------------------------
    @app.post("/api/memories/{memory_id}/update")
    async def memory_update(
        memory_id: str,
        payload: MemoryUpdateRequest,
        request: Request,
        _: Session = Depends(require_csrf),
    ) -> Any:
        return await _rpc(
            request,
            "update_memory",
            {
                "memory_id": memory_id,
                "content": payload.content,
                "expected_version": payload.expected_version,
                "change_reason": payload.change_reason,
                "actor": ADMIN_ACTOR,
            },
        )

    @app.post("/api/memories/{memory_id}/status")
    async def memory_status(
        memory_id: str,
        payload: MemoryStatusRequest,
        request: Request,
        _: Session = Depends(require_csrf),
    ) -> Any:
        params: dict[str, Any] = {
            "memory_id": memory_id,
            "status": payload.status,
            "actor": ADMIN_ACTOR,
        }
        if payload.superseded_by is not None:
            params["superseded_by"] = payload.superseded_by
        return await _rpc(request, "update_memory_status", params)

    @app.delete("/api/memories/{memory_id}")
    async def memory_delete(
        memory_id: str,
        payload: MemoryDeleteRequest,
        request: Request,
        _: Session = Depends(require_csrf),
    ) -> Any:
        return await _rpc(
            request,
            "delete_memory",
            {
                "memory_id": memory_id,
                "reason": payload.reason,
                "actor": ADMIN_ACTOR,
            },
        )

    @app.post("/api/candidates/{candidate_id}/approve")
    async def candidate_approve(
        candidate_id: str,
        payload: CandidateApproveRequest,
        request: Request,
        _: Session = Depends(require_csrf),
    ) -> Any:
        params: dict[str, Any] = {
            "candidate_id": candidate_id,
            "project_id": payload.project_id,
            "evidence_digest": payload.evidence_digest,
            "actor": ADMIN_ACTOR,
        }
        if payload.expected_version is not None:
            params["expected_version"] = payload.expected_version
        if payload.change_reason is not None:
            params["change_reason"] = payload.change_reason
        return await _rpc(request, "approve_candidate", params)

    @app.post("/api/candidates/{candidate_id}/reject")
    async def candidate_reject(
        candidate_id: str,
        payload: CandidateRejectRequest,
        request: Request,
        _: Session = Depends(require_csrf),
    ) -> Any:
        return await _rpc(
            request,
            "reject_candidate",
            {
                "candidate_id": candidate_id,
                "project_id": payload.project_id,
                "reason": payload.reason,
                "actor": ADMIN_ACTOR,
            },
        )

    @app.post("/api/outbox/replay")
    async def outbox_replay(
        request: Request,
        payload: Optional[ReplayRequest] = Body(default=None),
        _: Session = Depends(require_csrf),
    ) -> Any:
        task_ids = payload.task_ids if payload is not None else None
        return await _rpc(request, "replay", {"task_ids": task_ids})

    @app.post("/api/system/model/load")
    async def model_load(
        request: Request, _: Session = Depends(require_csrf)
    ) -> Any:
        return await _rpc(request, "load")

    @app.post("/api/system/model/unload")
    async def model_unload(
        request: Request, _: Session = Depends(require_csrf)
    ) -> Any:
        return await _rpc(request, "unload")

    @app.post("/api/collections/{name}/snapshot")
    async def collection_snapshot(
        name: str, request: Request, _: Session = Depends(require_csrf)
    ) -> Any:
        return await _rpc(request, "snapshot", {"collection_name": name})

    # ----- agent registry ----------------------------------------------------
    def _registry_path() -> str:
        return os.environ.get("AMR_AGENT_REGISTRY_FILE", "data/agents/registry.json")

    async def _agent_audit(request: Request, action: str, target: str, detail: dict[str, Any]) -> bool:
        try:
            result = await _rpc(
                request,
                "record_audit",
                {"action": action, "target": target, "detail": detail, "actor": ADMIN_ACTOR},
            )
            return result.get("status") == "ok"
        except Exception:
            # Keep the committed change and one-time credential available to the operator.
            logging.getLogger(__name__).warning("Agent audit not confirmed for %s", action)
            return False

    @app.get("/api/agents")
    async def agents_list(request: Request, _: Session = Depends(require_session)) -> Any:
        try:
            agents = await asyncio.to_thread(list_agents, _registry_path())
        except RegistryError as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from None
        return {
            "agents": agents,
            "templates": [
                {"key": key, "label": value["label"], "tools": value["tools"]}
                for key, value in TEMPLATES.items()
            ],
            "tool_catalog": list(TOOL_CATALOG),
        }

    @app.post("/api/agents")
    async def agents_create(
        payload: AgentCreateRequest,
        request: Request,
        _: Session = Depends(require_csrf),
    ) -> Any:
        try:
            agent, token = await asyncio.to_thread(
                create_agent,
                payload.agent_id,
                payload.tools,
                display_name=payload.display_name,
                enabled=payload.enabled,
                token=payload.token,
                path=_registry_path(),
            )
        except RegistryError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None
        recorded = await _agent_audit(request, "admin.agent.create", agent["agent_id"], {"tools": agent["tools"]})
        return {"audit_recorded": recorded, "agent": agent, "token": token}

    @app.patch("/api/agents/{agent_id}")
    async def agents_update(
        agent_id: str,
        payload: AgentUpdateRequest,
        request: Request,
        _: Session = Depends(require_csrf),
    ) -> Any:
        try:
            agent = await asyncio.to_thread(
                update_agent,
                agent_id,
                display_name=payload.display_name,
                tools=payload.tools,
                enabled=payload.enabled,
                token=payload.token,
                path=_registry_path(),
            )
        except RegistryError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None
        recorded = await _agent_audit(
            request,
            "admin.agent.update",
            agent_id,
            {
                "enabled": agent["enabled"],
                "tools": agent["tools"],
                "display_name": agent["display_name"],
            },
        )
        return {"audit_recorded": recorded, "agent": agent}

    @app.post("/api/agents/{agent_id}/rotate")
    async def agents_rotate(
        agent_id: str,
        request: Request,
        _: Session = Depends(require_csrf),
    ) -> Any:
        try:
            agent, token = await asyncio.to_thread(rotate_token, agent_id, path=_registry_path())
        except RegistryError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None
        recorded = await _agent_audit(request, "admin.agent.rotate", agent_id, {})
        return {"audit_recorded": recorded, "agent": agent, "token": token}

    @app.delete("/api/agents/{agent_id}")
    async def agents_delete(
        agent_id: str,
        request: Request,
        reason: str = Query(default="", max_length=200),
        _: Session = Depends(require_csrf),
    ) -> Any:
        try:
            agent = await asyncio.to_thread(delete_agent, agent_id, path=_registry_path())
        except RegistryError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None
        recorded = await _agent_audit(request, "admin.agent.delete", agent_id, {"reason": reason})
        return {"audit_recorded": recorded, "agent": agent}

    @app.get("/api/agents/export")
    async def agents_export(request: Request, _: Session = Depends(require_session)) -> Any:
        try:
            return await asyncio.to_thread(export_registry, _registry_path())
        except RegistryError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None

    @app.post("/api/agents/import")
    async def agents_import(
        payload: dict[str, Any],
        request: Request,
        _: Session = Depends(require_csrf),
    ) -> Any:
        try:
            result = await asyncio.to_thread(import_registry, payload, _registry_path())
        except RegistryError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None
        recorded = await _agent_audit(request, "admin.agent.import", "registry", {"total": result.get("total")})
        return {**result, "audit_recorded": recorded}

    # ----- structured runtime config ----------------------------------------
    @app.get("/api/config")
    async def get_config_endpoint(
        request: Request, _: Session = Depends(require_session)
    ) -> Any:
        return await _rpc(request, "get_config")

    @app.patch("/api/config")
    async def update_config_endpoint(
        payload: ConfigUpdateRequest,
        request: Request,
        _: Session = Depends(require_csrf),
    ) -> Any:
        try:
            return await _rpc(request, "update_config", payload.model_dump(exclude_none=True))
        except AdminRPCError as exc:
            # Field validation messages are intentionally operator-facing.
            # Never expose transport/path/credential failures.
            if exc.code == -32602:
                raise HTTPException(status_code=400, detail=exc.message) from None
            raise

    # ----- admin settings ----------------------------------------------------
    @app.get("/api/settings")
    async def get_settings_endpoint(
        request: Request, _: Session = Depends(require_session)
    ) -> Any:
        return _get_settings(request).public_dict()

    @app.get("/api/settings/cert")
    async def get_settings_cert(
        request: Request, _: Session = Depends(require_session)
    ) -> Any:
        current = _get_settings(request)
        if not current.tls.cert_file:
            return {"configured": False}
        try:
            info = certificate_info_from_file(current.tls.cert_file)
        except Exception:
            return {"configured": False}
        return {"configured": True, **info}

    @app.post("/api/settings/tls")
    async def upload_tls(
        payload: TLSRequest,
        request: Request,
        _: Session = Depends(require_csrf),
    ) -> Any:
        lock: threading.RLock = request.app.state.settings_lock
        with lock:
            current = _get_settings(request)
            client_ca_pem = payload.client_ca_pem
            if payload.require_client_cert and not client_ca_pem:
                existing_ca = current.tls.client_ca_file
                if existing_ca and Path(existing_ca).is_file():
                    try:
                        client_ca_pem = Path(existing_ca).read_text(encoding="utf-8")
                    except OSError:
                        client_ca_pem = None
                if not client_ca_pem:
                    raise HTTPException(
                        status_code=400,
                        detail="client CA is required when client certificate authentication is enabled",
                    )
            try:
                material = validate_certificate_material(
                    payload.cert_pem,
                    payload.key_pem,
                    client_ca_pem,
                    require_client_cert=payload.require_client_cert,
                )
            except CertificateValidationError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from None
            except Exception:
                raise HTTPException(status_code=400, detail="invalid TLS material") from None
            try:
                paths = write_tls_material(
                    current.data_dir,
                    payload.cert_pem,
                    payload.key_pem,
                    client_ca_pem,
                )
            except (OSError, ValueError):
                raise HTTPException(
                    status_code=500, detail="unable to save TLS material"
                ) from None
            client_ca_file = paths.get("client_ca_file") or current.tls.client_ca_file
            candidate = dataclasses.replace(
                current,
                tls=TLSSettings(
                    enabled=True,
                    cert_file=paths["cert_file"],
                    key_file=paths["key_file"],
                    client_ca_file=client_ca_file,
                    require_client_cert=payload.require_client_cert,
                ),
            )
            try:
                candidate.save()
            except (OSError, ValueError):
                raise HTTPException(
                    status_code=500, detail="unable to save TLS settings"
                ) from None
            # Keep the live object identity stable for request-scoped readers
            # (and for CLI/tests holding a reference).
            current.tls = candidate.tls
        return {"restart_required": True, "configured": True, **material.info}

    @app.put("/api/settings/access")
    async def update_access(
        payload: AccessUpdateRequest,
        request: Request,
        _: Session = Depends(require_csrf),
    ) -> Any:
        current_ip = client_ip(request)
        try:
            new_access = AccessSettings(
                allow_cidrs=payload.allow_cidrs,
                deny_cidrs=payload.deny_cidrs,
                trusted_proxies=payload.trusted_proxies,
            )
        except (ValueError, TypeError):
            raise HTTPException(status_code=400, detail="invalid CIDR in access rules") from None

        peer = request.client.host if request.client else None
        new_effective_ip = resolve_client_ip(
            peer,
            request.headers.get("x-forwarded-for"),
            request.headers.get("x-real-ip"),
            new_access.trusted_proxies,
        )
        would_block = not is_ip_allowed(
            current_ip, new_access.allow_cidrs, new_access.deny_cidrs
        ) or not is_ip_allowed(
            new_effective_ip, new_access.allow_cidrs, new_access.deny_cidrs
        )
        if would_block and not payload.confirm_lockout:
            raise HTTPException(
                status_code=400,
                detail="access rules would block the current client; set confirm_lockout=true",
            )

        lock: threading.RLock = request.app.state.settings_lock
        with lock:
            current = _get_settings(request)
            candidate = dataclasses.replace(current, access=new_access)
            try:
                candidate.save()
            except (OSError, ValueError):
                raise HTTPException(
                    status_code=500, detail="unable to save access settings"
                ) from None
            current.access = candidate.access
        return {"access": candidate.access.to_dict()}

    @app.post("/api/settings/password")
    async def change_password(
        payload: PasswordChangeRequest,
        request: Request,
        _: Session = Depends(require_csrf),
    ) -> Any:
        if len(payload.new_password) < 12:
            raise HTTPException(
                status_code=400,
                detail="new password must be at least 12 characters",
            )
        lock: threading.RLock = request.app.state.settings_lock
        with lock:
            current = _get_settings(request)
            if not current.auth.password_hash:
                raise HTTPException(
                    status_code=503, detail="admin password is not configured"
                )
            if not verify_password(
                payload.current_password, current.auth.password_hash
            ):
                raise HTTPException(
                    status_code=400, detail="current password is incorrect"
                )
            new_hash = hash_password(payload.new_password)
            candidate = dataclasses.replace(
                current,
                auth=dataclasses.replace(current.auth, password_hash=new_hash),
            )
            try:
                candidate.save()
            except (OSError, ValueError):
                raise HTTPException(
                    status_code=500, detail="unable to save password"
                ) from None
            current.auth = candidate.auth
        return {"ok": True}

    # ----- SPA static files (history fallback) ------------------------------
    @app.get("/{full_path:path}", include_in_schema=False)
    async def serve_spa(full_path: str, request: Request) -> Any:
        if _is_api_path("/" + full_path):
            raise HTTPException(status_code=404, detail="not found")
        dist: Path = request.app.state.web_dist
        index = dist / "index.html"
        if not index.is_file():
            raise HTTPException(status_code=404, detail="console UI is not built")
        if full_path:
            try:
                candidate = (dist / full_path).resolve()
                candidate.relative_to(dist.resolve())
            except (ValueError, OSError):
                raise HTTPException(status_code=404, detail="not found") from None
            parts = Path(full_path).parts
            if (
                candidate.is_file()
                and not any(part.startswith(".") for part in parts)
            ):
                return FileResponse(candidate)
            if Path(full_path).suffix:
                raise HTTPException(status_code=404, detail="not found")
        return FileResponse(index)

    return app
