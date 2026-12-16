"""Shared, daemon-free helpers for the admin web tests.

Only in-process FastAPI TestClient traffic is used: no sockets, no daemon and
no external network.  The fake RPC client mirrors the guaranteed result
shapes from the daemon admin API.
"""
from __future__ import annotations

import ipaddress
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID

from src.admin.web.settings import load_settings

PASSWORD = "correct horse battery staple"


def make_settings(tmp_path: Path, password: str = PASSWORD, **env: str):
    environment = {"AMR_ADMIN_PASSWORD": password}
    environment.update(env)
    return load_settings(tmp_path, env=environment)


def make_app(tmp_path: Path, fake: Optional["FakeAdminRPC"] = None, **env: str):
    from src.admin.web.app import create_app

    settings = make_settings(tmp_path, **env)
    fake = fake or FakeAdminRPC()
    return create_app(settings, rpc_client_factory=lambda: fake), fake, settings


def login(client, password: str = PASSWORD) -> str:
    response = client.post("/api/auth/login", json={"password": password})
    assert response.status_code == 200, response.text
    return response.json()["csrf_token"]


def csrf_headers(token: str) -> dict[str, str]:
    return {"X-CSRF-Token": token}


# ---------------------------------------------------------------------------
# Fake admin RPC
# ---------------------------------------------------------------------------


class FakeAdminRPC:
    """Typed fake matching ``src.admin.rpc.AdminClient`` helper names."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.error: Optional[BaseException] = None
        self.errors: dict[str, BaseException] = {}
        self.results: dict[str, Any] = {}

    def _record(self, method: str, params: dict[str, Any]) -> Any:
        self.calls.append((method, params))
        error = self.errors.get(method) or self.error
        if error is not None:
            raise error
        if method in self.results:
            return self.results[method]
        return self._default(method, params)

    def record_audit(self, **params: Any) -> Any:
        return self._record("record_audit", params)

    def get_config(self) -> Any:
        return self._record("get_config", {})

    def update_config(self, **params: Any) -> Any:
        return self._record("update_config", params)

    @staticmethod
    def _default(method: str, params: dict[str, Any]) -> Any:
        if method == "overview":
            return {
                "version": "2.3.0",
                "generated_at": "2026-01-01T00:00:00Z",
                "degraded": [],
                "model": {"state": "ready", "ok": True, "name": "bge-m3", "device": "cpu", "error": None},
                "sqlite": {"ok": True, "path": "/data/amr/sessions.db", "size_bytes": 4096, "error": None},
                "qdrant": {"ok": True, "url": "http://127.0.0.1:6333", "error": None},
                "memory_counts": {"total": 3, "by_status": {"ACTIVE": 3}, "by_project": {"global": 3}},
                "candidate_counts": {"pending": 1},
                "outbox_counts": {
                    "total": 2,
                    "by_status": {"pending": 1, "done": 1, "dead_letter": 0},
                    "oldest_pending_at": 100,
                    "oldest_pending_age_seconds": 5,
                },
                "session_count": 1,
                "message_count": 2,
                "db_size_bytes": 4096,
            }
        if method == "projects":
            return {"projects": ["global", "demo"], "total": 2}
        if method == "list_memories":
            return {
                "items": [
                    {
                        "memory_id": "m1",
                        "project_id": params.get("project_id", "global"),
                        "type": "general",
                        "status": "ACTIVE",
                        "version": 1,
                        "content_snippet": "hello",
                        "content_length": 5,
                        "content_truncated": False,
                        "source_agent": "agent",
                        "collection_name": "ai_memory",
                        "projection_class": "memory",
                        "projection_revision": 1,
                        "created_at": 1,
                        "updated_at": 2,
                    }
                ],
                "total": 1,
                "limit": params.get("limit", 20),
                "offset": params.get("offset", 0),
            }
        if method == "get_memory":
            memory_id = params.get("memory_id")
            return {
                "memory": {"memory_id": memory_id, "content": "hello", "version": 1},
                "revisions": [{"id": 1, "memory_id": memory_id, "version": 1, "content": "hello"}],
                "evidence": [{"message_id": "msg1", "session_id": "s1"}],
                "audit": [{"source": "memory", "id": 1, "memory_id": memory_id}],
            }
        if method == "update_memory":
            return {"memory_id": params.get("memory_id"), "status": "ACTIVE", "projection_status": "pending"}
        if method == "update_memory_status":
            return {
                "memory_id": params.get("memory_id"),
                "previous_status": "ACTIVE",
                "current_status": params.get("status"),
                "projection_status": "pending",
            }
        if method == "delete_memory":
            return {"memory_id": params.get("memory_id"), "projection_status": "pending"}
        if method == "list_candidates":
            return {
                "candidates": [
                    {
                        "candidate_id": "c1",
                        "project_id": params.get("project_id"),
                        "session_id": "s1",
                        "operation": "EXTRACT",
                        "target_memory": None,
                        "content": "candidate",
                        "evidence_source_ids": ["msg1"],
                        "evidence_messages": [{"message_id": "msg1"}],
                        "evidence_digest": "a" * 64,
                        "extracted_spans": [],
                        "state": "PENDING",
                    }
                ],
                "results_truncated": False,
            }
        if method == "approve_candidate":
            return {
                "candidate_id": params.get("candidate_id"),
                "memory_id": "m-new",
                "status": "APPLIED",
                "projection_status": "pending",
            }
        if method == "reject_candidate":
            return {
                "candidate_id": params.get("candidate_id"),
                "status": "REJECTED",
                "rejection_reason": params.get("reason"),
                "processed_at": 1,
            }
        if method == "outbox_summary":
            return {
                "total": 2,
                "by_status": {"pending": 1, "done": 1, "dead_letter": 0},
                "oldest_pending_at": 100,
                "oldest_pending_age_seconds": 5,
            }
        if method == "dead_letters":
            return {
                "dead_letters": [
                    {
                        "id": 7,
                        "collections": "ai_memory",
                        "target_collection": "ai_memory",
                        "memory_id": "m1",
                        "revision": 1,
                        "projection_revision": 1,
                        "retry_count": 3,
                        "last_error": "boom",
                        "dead_letter_at": 1,
                    }
                ],
                "total": 1,
            }
        if method == "replay":
            ids = params.get("task_ids") or []
            return {"status": "ok", "replayed_count": len(ids), "task_ids": ids}
        if method == "list_sessions":
            return {
                "items": [
                    {
                        "session_id": "s1",
                        "agent_id": params.get("agent", "agent"),
                        "project_id": params.get("project_id", "global"),
                        "started_at": 1,
                        "ended_at": None,
                        "message_count": 2,
                        "status": "active",
                    }
                ],
                "total": 1,
                "limit": params.get("limit", 20),
                "offset": params.get("offset", 0),
            }
        if method == "get_session":
            session_id = params.get("session_id")
            return {
                "session": {"session_id": session_id, "agent_id": "agent"},
                "messages": [{"message_id": "msg1", "role": "user", "content": "hi", "sequence": 1}],
                "message_count": 1,
                "messages_truncated": False,
                "checkpoints": [],
            }
        if method == "audit":
            return {
                "items": [
                    {
                        "source": "admin",
                        "id": 1,
                        "memory_id": params.get("memory_id"),
                        "target": "m1",
                        "actor": "admin",
                        "action": "admin.memory.update",
                        "detail": "{}",
                        "created_at": 1,
                    }
                ],
                "total": 1,
                "limit": params.get("limit", 50),
            }
        if method == "system_info":
            return {
                "version": "2.3.0",
                "allowed_agents": ["agent"],
                "denied_agents": [],
                "collections": ["ai_memory"],
                "db_path": "/data/amr/sessions.db",
                "model": {"state": "ready", "ok": True, "name": "bge-m3", "device": "cpu"},
                "config": {"server": {}, "qdrant": {"api_key_set": False}},
            }
        if method == "collections":
            return {"ai_memory": {"points_count": 3}}
        if method == "snapshot":
            return {"collection": params.get("collection_name"), "snapshot_name": "snap-1"}
        if method == "load":
            return {"status": "loaded", "state": "ready"}
        if method == "unload":
            return {"status": "unloaded", "state": "idle"}
        if method == "record_audit":
            return {"status": "ok"}
        if method == "get_config":
            return {
                "version": 1,
                "overrides_path": "/tmp/overrides.json",
                "fields": [
                    {"key": "model.device", "section": "模型", "label": "运行设备", "type": "select",
                     "options": ["cpu", "cuda"], "apply": "restart", "value": "cpu", "source": "config", "editable": True},
                    {"key": "search.default_score_threshold", "section": "检索", "label": "默认分数阈值",
                     "type": "float", "apply": "live", "value": 0.5, "source": "config", "editable": True},
                ],
                "sections": ["模型", "检索"],
            }
        if method == "update_config":
            return {"updated": sorted(params.get("updates", {})), "restart_required": [], "config": {"fields": []}}
        raise AssertionError(f"unexpected fake RPC method: {method}")

    # Every typed helper below accepts the keyword arguments used by the app.
    async def overview(self, **params: Any) -> Any:
        return self._record("overview", params)

    async def projects(self, **params: Any) -> Any:
        return self._record("projects", params)

    async def list_memories(self, **params: Any) -> Any:
        return self._record("list_memories", params)

    async def get_memory(self, **params: Any) -> Any:
        return self._record("get_memory", params)

    async def update_memory(self, **params: Any) -> Any:
        return self._record("update_memory", params)

    async def update_memory_status(self, **params: Any) -> Any:
        return self._record("update_memory_status", params)

    async def delete_memory(self, **params: Any) -> Any:
        return self._record("delete_memory", params)

    async def list_candidates(self, **params: Any) -> Any:
        return self._record("list_candidates", params)

    async def approve_candidate(self, **params: Any) -> Any:
        return self._record("approve_candidate", params)

    async def reject_candidate(self, **params: Any) -> Any:
        return self._record("reject_candidate", params)

    async def outbox_summary(self, **params: Any) -> Any:
        return self._record("outbox_summary", params)

    async def dead_letters(self, **params: Any) -> Any:
        return self._record("dead_letters", params)

    async def replay(self, **params: Any) -> Any:
        return self._record("replay", params)

    async def list_sessions(self, **params: Any) -> Any:
        return self._record("list_sessions", params)

    async def get_session(self, **params: Any) -> Any:
        return self._record("get_session", params)

    async def audit(self, **params: Any) -> Any:
        return self._record("audit", params)

    async def system_info(self, **params: Any) -> Any:
        return self._record("system_info", params)

    async def collections(self, **params: Any) -> Any:
        return self._record("collections", params)

    async def snapshot(self, **params: Any) -> Any:
        return self._record("snapshot", params)

    async def load(self, **params: Any) -> Any:
        return self._record("load", params)

    async def unload(self, **params: Any) -> Any:
        return self._record("unload", params)

    def last_call(self, method: str) -> dict[str, Any]:
        for name, params in reversed(self.calls):
            if name == method:
                return params
        raise AssertionError(f"{method} was not called")


# ---------------------------------------------------------------------------
# Certificate fixtures (generated locally, never over the network)
# ---------------------------------------------------------------------------


def make_key(key_size: int = 2048) -> rsa.RSAPrivateKey:
    return rsa.generate_private_key(public_exponent=65537, key_size=key_size)


def make_certificate(
    key: rsa.RSAPrivateKey,
    *,
    issuer_key: Optional[rsa.RSAPrivateKey] = None,
    issuer_certificate: Optional[x509.Certificate] = None,
    common_name: str = "amr.local",
    ca: bool = False,
    days: int = 30,
    san: Optional[list[Any]] = None,
    not_before: Optional[datetime] = None,
    not_after: Optional[datetime] = None,
) -> x509.Certificate:
    now = datetime.now(timezone.utc)
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, common_name)])
    issuer = issuer_certificate.subject if issuer_certificate is not None else subject
    builder = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(issuer)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(not_before or (now - timedelta(minutes=1)))
        .not_valid_after(not_after or (now + timedelta(days=days)))
        .add_extension(x509.BasicConstraints(ca=ca, path_length=None), critical=True)
    )
    if san:
        builder = builder.add_extension(
            x509.SubjectAlternativeName(san), critical=False
        )
    return builder.sign(issuer_key or key, hashes.SHA256())


def pem_certificate(certificate: x509.Certificate) -> str:
    return certificate.public_bytes(serialization.Encoding.PEM).decode("ascii")


def pem_key(key: rsa.RSAPrivateKey) -> str:
    return key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ).decode("ascii")


def make_ca(common_name: str = "AMR Test CA") -> tuple[rsa.RSAPrivateKey, x509.Certificate]:
    key = make_key()
    cert = make_certificate(key, common_name=common_name, ca=True, days=60)
    return key, cert


def default_san() -> list[Any]:
    return [
        x509.DNSName("localhost"),
        x509.IPAddress(ipaddress.ip_address("127.0.0.1")),
    ]
