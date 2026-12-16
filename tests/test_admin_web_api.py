"""HTTP API contract, RPC proxying, settings and TLS tests (no daemon/network)."""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from src.admin.rpc import AdminRPCError
from src.admin.web.app import create_app
from src.admin.web.settings import load_settings, verify_password
from tests.admin_web_test_utils import (
    PASSWORD,
    FakeAdminRPC,
    csrf_headers,
    default_san,
    login,
    make_app,
    make_certificate,
    make_key,
    pem_certificate,
    pem_key,
)


@pytest.fixture
def api(tmp_path: Path):
    app, fake, settings = make_app(tmp_path)
    client = TestClient(app)
    csrf = login(client)
    yield client, fake, settings, csrf


def test_read_endpoints_proxy_daemon_shapes(api) -> None:
    client, fake, _, _ = api

    overview = client.get("/api/overview")
    assert overview.status_code == 200
    body = overview.json()
    assert body["version"] == "2.3.0"
    assert body["memory_counts"]["total"] == 3
    assert body["outbox_counts"]["by_status"]["pending"] == 1
    assert body["model"]["state"] == "ready"

    assert client.get("/api/projects").json() == {
        "projects": ["global", "demo"],
        "total": 2,
    }

    memories = client.get(
        "/api/memories?q=hello&project_id=global&type=general&status=ACTIVE&limit=5&offset=2"
    )
    assert memories.status_code == 200
    assert memories.json()["items"][0]["memory_id"] == "m1"
    assert memories.json()["limit"] == 5
    assert memories.json()["offset"] == 2
    assert fake.last_call("list_memories") == {
        "q": "hello",
        "project_id": "global",
        "type": "general",
        "status": "ACTIVE",
        "limit": 5,
        "offset": 2,
    }

    detail = client.get("/api/memories/m1")
    assert detail.status_code == 200
    assert detail.json()["memory"]["memory_id"] == "m1"
    assert detail.json()["revisions"]
    assert detail.json()["evidence"]
    assert detail.json()["audit"]

    candidates = client.get("/api/candidates?project_id=global")
    assert candidates.status_code == 200
    assert candidates.json()["candidates"][0]["candidate_id"] == "c1"

    outbox = client.get("/api/outbox")
    assert outbox.status_code == 200
    assert outbox.json()["by_status"]["dead_letter"] == 0

    dead = client.get("/api/outbox/dead-letters?limit=3")
    assert dead.status_code == 200
    assert dead.json()["dead_letters"][0]["id"] == 7
    assert fake.last_call("dead_letters") == {"limit": 3}

    sessions = client.get("/api/sessions?project_id=global&agent=agent&limit=7")
    assert sessions.status_code == 200
    assert sessions.json()["items"][0]["session_id"] == "s1"
    assert fake.last_call("list_sessions") == {
        "project_id": "global",
        "agent": "agent",
        "limit": 7,
        "offset": 0,
    }

    session_detail = client.get("/api/sessions/s1")
    assert session_detail.status_code == 200
    assert session_detail.json()["session"]["session_id"] == "s1"
    assert session_detail.json()["messages"]

    audit = client.get("/api/audit?limit=10&memory_id=m1")
    assert audit.status_code == 200
    assert audit.json()["items"][0]["source"] == "admin"
    assert fake.last_call("audit") == {"limit": 10, "memory_id": "m1"}

    system = client.get("/api/system")
    assert system.status_code == 200
    assert system.json()["version"] == "2.3.0"

    collections = client.get("/api/collections")
    assert collections.status_code == 200
    assert collections.json() == {"ai_memory": {"points_count": 3}}


def test_memory_writes_inject_actor_and_csrf(api) -> None:
    client, fake, _, csrf = api
    headers = csrf_headers(csrf)

    update = client.post(
        "/api/memories/m1/update",
        json={"content": "new", "expected_version": 2, "change_reason": "typo"},
        headers=headers,
    )
    assert update.status_code == 200
    assert fake.last_call("update_memory") == {
        "memory_id": "m1",
        "content": "new",
        "expected_version": 2,
        "change_reason": "typo",
        "actor": "admin",
    }

    status = client.post(
        "/api/memories/m1/status",
        json={"status": "HISTORICAL", "superseded_by": "m2"},
        headers=headers,
    )
    assert status.status_code == 200
    assert fake.last_call("update_memory_status") == {
        "memory_id": "m1",
        "status": "HISTORICAL",
        "superseded_by": "m2",
        "actor": "admin",
    }

    deleted = client.request(
        "DELETE",
        "/api/memories/m1",
        json={"reason": "obsolete"},
        headers=headers,
    )
    assert deleted.status_code == 200
    assert fake.last_call("delete_memory") == {
        "memory_id": "m1",
        "reason": "obsolete",
        "actor": "admin",
    }

    assert client.post(
        "/api/memories/m1/update",
        json={"content": "x", "expected_version": 1, "change_reason": "r"},
    ).status_code == 403


def test_candidate_and_collection_writes(api) -> None:
    client, fake, _, csrf = api
    headers = csrf_headers(csrf)

    approve = client.post(
        "/api/candidates/c1/approve",
        json={
            "project_id": "global",
            "evidence_digest": "a" * 64,
            "expected_version": 2,
            "change_reason": "reviewed",
        },
        headers=headers,
    )
    assert approve.status_code == 200
    assert fake.last_call("approve_candidate") == {
        "candidate_id": "c1",
        "project_id": "global",
        "evidence_digest": "a" * 64,
        "expected_version": 2,
        "change_reason": "reviewed",
        "actor": "admin",
    }

    reject = client.post(
        "/api/candidates/c1/reject",
        json={"project_id": "global", "reason": "unsupported"},
        headers=headers,
    )
    assert reject.status_code == 200
    assert fake.last_call("reject_candidate") == {
        "candidate_id": "c1",
        "project_id": "global",
        "reason": "unsupported",
        "actor": "admin",
    }

    replay = client.post(
        "/api/outbox/replay", json={"task_ids": [1, 2]}, headers=headers
    )
    assert replay.status_code == 200
    assert replay.json() == {"status": "ok", "replayed_count": 2, "task_ids": [1, 2]}

    load = client.post("/api/system/model/load", headers=headers)
    assert load.status_code == 200
    assert load.json()["status"] == "loaded"
    unload = client.post("/api/system/model/unload", headers=headers)
    assert unload.status_code == 200
    assert unload.json()["status"] == "unloaded"

    snapshot = client.post("/api/collections/ai_memory/snapshot", headers=headers)
    assert snapshot.status_code == 200
    assert snapshot.json() == {
        "collection": "ai_memory",
        "snapshot_name": "snap-1",
    }
    assert fake.last_call("snapshot") == {"collection_name": "ai_memory"}


@pytest.mark.parametrize(
    ("code", "expected"),
    [
        (-32005, 404),
        (-32002, 409),
        (-32602, 400),
        (-32601, 502),
        (-32001, 502),
        (-32603, 502),
        ("NOT_FOUND", 404),
        ("VERSION_CONFLICT", 409),
        ("INVALID_ARGUMENT", 400),
    ],
)
def test_admin_rpc_errors_map_to_http_status(api, code, expected) -> None:
    client, fake, _, _ = api
    fake.errors["overview"] = AdminRPCError(code, "daemon detail that must not leak")
    response = client.get("/api/overview")
    assert response.status_code == expected
    payload = response.json()
    assert "daemon detail" not in response.text
    assert "detail" in payload
    if expected == 409:
        assert payload.get("current_version") is None


def test_version_conflict_includes_current_version(api) -> None:
    client, fake, _, _ = api
    fake.errors["overview"] = AdminRPCError(
        -32002, "conflict", {"current_version": 9}
    )
    response = client.get("/api/overview")
    assert response.status_code == 409
    assert response.json() == {"detail": "version conflict", "current_version": 9}


def test_transport_errors_map_to_502(api) -> None:
    client, fake, _, _ = api
    for error in (ConnectionError("no socket"), TimeoutError(), RuntimeError("bad")):
        fake.errors["overview"] = error
        response = client.get("/api/overview")
        assert response.status_code == 502
        assert response.json() == {"detail": "admin service unavailable"}


def test_every_api_read_requires_session(tmp_path: Path) -> None:
    app, _, _ = make_app(tmp_path)
    client = TestClient(app)
    paths = [
        "/api/overview",
        "/api/projects",
        "/api/memories",
        "/api/candidates?project_id=global",
        "/api/outbox",
        "/api/outbox/dead-letters",
        "/api/sessions",
        "/api/audit",
        "/api/system",
        "/api/settings",
        "/api/settings/cert",
        "/api/collections",
    ]
    for path in paths:
        response = client.get(path)
        assert response.status_code == 401, path


def test_validation_and_not_found_responses(api) -> None:
    client, fake, _, csrf = api
    headers = csrf_headers(csrf)
    assert client.get("/api/memories?limit=0").status_code == 422
    assert client.get("/api/candidates").status_code == 422
    assert client.post("/api/memories/m1/update", json={}, headers=headers).status_code == 422
    assert client.get("/api/nope").status_code == 404


def test_settings_redaction(api) -> None:
    client, _, settings, _ = api
    response = client.get("/api/settings")
    assert response.status_code == 200
    rendered = json.dumps(response.json())
    assert "password_hash" not in rendered
    assert settings.auth.password_hash not in rendered
    assert "PRIVATE KEY" not in rendered
    body = response.json()
    assert body["auth"]["password_set"] is True
    assert body["auth"]["session_ttl_seconds"] == 43200
    assert body["tls"]["enabled"] is False
    assert body["access"]["allow_cidrs"] == ["127.0.0.1/32", "::1/128"]


def test_access_update_normalizes_and_requires_lockout_confirmation(api) -> None:
    client, _, settings, csrf = api
    headers = csrf_headers(csrf)

    blocked = client.put(
        "/api/settings/access",
        json={
            "allow_cidrs": ["10.0.0.0/8"],
            "deny_cidrs": [],
            "trusted_proxies": [],
        },
        headers=headers,
    )
    assert blocked.status_code == 400
    assert "confirm_lockout" in blocked.json()["detail"]
    assert load_settings(settings.data_dir, env={}).access.allow_cidrs == [
        "127.0.0.1/32",
        "::1/128",
    ]

    confirmed = client.put(
        "/api/settings/access",
        json={
            "allow_cidrs": ["::ffff:10.1.2.3/128"],
            "deny_cidrs": ["10.1.2.4/32"],
            "trusted_proxies": ["127.0.0.1/32"],
            "confirm_lockout": True,
        },
        headers=headers,
    )
    assert confirmed.status_code == 200
    assert confirmed.json()["access"] == {
        "allow_cidrs": ["10.1.2.3/32"],
        "deny_cidrs": ["10.1.2.4/32"],
        "trusted_proxies": ["127.0.0.1/32"],
    }
    persisted = load_settings(settings.data_dir, env={})
    assert persisted.access.allow_cidrs == ["10.1.2.3/32"]

    # The new rules now block the TestClient loopback peer.
    assert client.get("/api/settings").status_code == 403


def test_password_change_requires_current_and_minimum_length(api) -> None:
    client, _, settings, csrf = api
    headers = csrf_headers(csrf)

    wrong = client.post(
        "/api/settings/password",
        json={"current_password": "wrong", "new_password": "n" * 12},
        headers=headers,
    )
    assert wrong.status_code == 400

    short = client.post(
        "/api/settings/password",
        json={"current_password": PASSWORD, "new_password": "short"},
        headers=headers,
    )
    assert short.status_code == 400
    assert verify_password(PASSWORD, settings.auth.password_hash)

    changed = client.post(
        "/api/settings/password",
        json={"current_password": PASSWORD, "new_password": "new password 123"},
        headers=headers,
    )
    assert changed.status_code == 200
    assert changed.json() == {"ok": True}
    assert verify_password("new password 123", settings.auth.password_hash)
    assert not verify_password(PASSWORD, settings.auth.password_hash)

    # Persisted atomically and effective for the next login.
    reloaded = load_settings(settings.data_dir, env={})
    assert verify_password("new password 123", reloaded.auth.password_hash)
    assert client.post(
        "/api/auth/login", json={"password": PASSWORD}
    ).status_code == 401
    assert client.post(
        "/api/auth/login", json={"password": "new password 123"}
    ).status_code == 200


def test_password_change_requires_csrf(api) -> None:
    client, _, settings, _ = api
    response = client.post(
        "/api/settings/password",
        json={"current_password": PASSWORD, "new_password": "new password 123"},
    )
    assert response.status_code == 403
    assert verify_password(PASSWORD, settings.auth.password_hash)


def test_certificate_endpoint_and_upload(api) -> None:
    client, _, settings, csrf = api
    headers = csrf_headers(csrf)

    assert client.get("/api/settings/cert").json() == {"configured": False}

    key = make_key()
    cert = make_certificate(key, san=default_san())
    uploaded = client.post(
        "/api/settings/tls",
        json={"cert_pem": pem_certificate(cert), "key_pem": pem_key(key)},
        headers=headers,
    )
    assert uploaded.status_code == 200
    body = uploaded.json()
    assert body["restart_required"] is True
    assert body["configured"] is True
    assert body["subject"] == "CN=amr.local"
    assert "PRIVATE KEY" not in uploaded.text
    assert pem_key(key) not in uploaded.text
    assert "BEGIN" not in uploaded.text

    cert_info = client.get("/api/settings/cert")
    assert cert_info.status_code == 200
    info = cert_info.json()
    assert info["configured"] is True
    assert info["issuer"] == "CN=amr.local"
    assert "DNS:localhost" in info["san"]
    assert info["fingerprint_sha256"]
    assert "PRIVATE KEY" not in cert_info.text

    stored_settings = load_settings(settings.data_dir, env={})
    assert stored_settings.tls.enabled is True
    assert Path(stored_settings.tls.cert_file).is_file()
    assert Path(stored_settings.tls.key_file).is_file()
    assert (
        Path(stored_settings.tls.cert_file).stat().st_mode & 0o777 == 0o600
    )
    assert (
        Path(stored_settings.tls.key_file).stat().st_mode & 0o777 == 0o600
    )
    public = client.get("/api/settings").json()
    assert public["tls"]["configured"] is True
    assert "PRIVATE KEY" not in json.dumps(public)


def test_certificate_upload_rejects_bad_material(api) -> None:
    client, _, _, csrf = api
    headers = csrf_headers(csrf)
    key = make_key()
    cert = make_certificate(key, san=default_san())
    other_key = make_key()
    expired = make_certificate(
        key,
        not_before=datetime.now(timezone.utc) - timedelta(days=3),
        not_after=datetime.now(timezone.utc) - timedelta(days=1),
    )

    mismatch = client.post(
        "/api/settings/tls",
        json={"cert_pem": pem_certificate(cert), "key_pem": pem_key(other_key)},
        headers=headers,
    )
    assert mismatch.status_code == 400

    bad_cert = client.post(
        "/api/settings/tls",
        json={"cert_pem": "garbage", "key_pem": pem_key(key)},
        headers=headers,
    )
    assert bad_cert.status_code == 400

    expired_response = client.post(
        "/api/settings/tls",
        json={"cert_pem": pem_certificate(expired), "key_pem": pem_key(key)},
        headers=headers,
    )
    assert expired_response.status_code == 400

    missing_ca = client.post(
        "/api/settings/tls",
        json={
            "cert_pem": pem_certificate(cert),
            "key_pem": pem_key(key),
            "require_client_cert": True,
        },
        headers=headers,
    )
    assert missing_ca.status_code == 400
    assert client.get("/api/settings/cert").json() == {"configured": False}


def test_certificate_upload_accepts_client_ca(api) -> None:
    client, _, settings, csrf = api
    headers = csrf_headers(csrf)
    key = make_key()
    cert = make_certificate(key, san=default_san())
    ca_key = make_key()
    ca_cert = make_certificate(ca_key, common_name="client-ca", ca=True)

    response = client.post(
        "/api/settings/tls",
        json={
            "cert_pem": pem_certificate(cert),
            "key_pem": pem_key(key),
            "client_ca_pem": pem_certificate(ca_cert),
            "require_client_cert": True,
        },
        headers=headers,
    )
    assert response.status_code == 200
    stored = load_settings(settings.data_dir, env={})
    assert stored.tls.require_client_cert is True
    assert Path(stored.tls.client_ca_file).is_file()
    assert Path(stored.tls.client_ca_file).stat().st_mode & 0o777 == 0o600


def test_spa_history_fallback(tmp_path: Path) -> None:
    dist = tmp_path / "dist"
    dist.mkdir()
    (dist / "index.html").write_text("<html>app</html>", encoding="utf-8")
    (dist / "app.js").write_text("console.log('x')", encoding="utf-8")

    settings = load_settings(tmp_path / "data", env={"AMR_ADMIN_PASSWORD": PASSWORD})
    app = create_app(settings, rpc_client_factory=lambda: FakeAdminRPC(), dist_dir=dist)
    client = TestClient(app)

    root = client.get("/")
    assert root.status_code == 200
    assert "app" in root.text
    assert root.headers["content-security-policy"].startswith("default-src 'self'")

    routed = client.get("/memories/123")
    assert routed.status_code == 200
    assert "app" in routed.text

    asset = client.get("/app.js")
    assert asset.status_code == 200
    assert "console.log" in asset.text

    assert client.get("/missing.js").status_code == 404
    assert client.get("/api/unknown").status_code == 404


def test_overview_only_exposes_backup_health(api, tmp_path, monkeypatch):
    import time
    monkeypatch.setenv("AMR_BACKUP_STATUS_DIR", str(tmp_path))
    client = api[0]
    assert client.get("/api/overview").json()["backup"]["state"] == "missing"
    (tmp_path / "last.json").write_text(json.dumps({
        "last_success": int(time.time()), "interval": 86400,
        "state": "ok", "private": "sensitive-path", "memories": 42, "collections": 2
    }))
    response = client.get("/api/overview")
    assert "sensitive-path" not in response.text
    assert response.json()["backup"]["memories"] == 42
