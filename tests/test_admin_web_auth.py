"""Login, session, CSRF and rate-limit tests (no daemon/network)."""
from __future__ import annotations

from pathlib import Path

from fastapi.testclient import TestClient

from src.admin.web.app import create_app
from src.admin.web.auth import LoginRateLimiter, SessionStore
from src.admin.web.settings import load_settings
from tests.admin_web_test_utils import (
    PASSWORD,
    FakeAdminRPC,
    csrf_headers,
    login,
    make_settings,
)

COOKIE = "amr_admin_session"


def _client(tmp_path: Path, fake: FakeAdminRPC | None = None) -> TestClient:
    settings = make_settings(tmp_path)
    return TestClient(create_app(settings, rpc_client_factory=lambda: fake or FakeAdminRPC()))


def test_login_sets_hardened_cookie_and_returns_csrf(tmp_path: Path) -> None:
    client = _client(tmp_path)
    response = client.post("/api/auth/login", json={"password": PASSWORD})

    assert response.status_code == 200
    token = response.json()["csrf_token"]
    assert isinstance(token, str) and len(token) >= 32
    cookie = response.headers["set-cookie"]
    assert cookie.startswith(f"{COOKIE}=")
    assert "HttpOnly" in cookie
    assert "SameSite=Strict" in cookie
    assert "Path=/" in cookie
    assert "Secure" not in cookie
    assert client.cookies.get(COOKIE)

    me = client.get("/api/auth/me")
    assert me.status_code == 200
    assert me.json() == {"authenticated": True, "csrf_token": token}


def test_login_failure_does_not_create_session(tmp_path: Path) -> None:
    client = _client(tmp_path)
    response = client.post("/api/auth/login", json={"password": "wrong password"})
    assert response.status_code == 401
    assert client.cookies.get(COOKIE) is None
    assert client.get("/api/auth/me").json() == {
        "authenticated": False,
        "csrf_token": None,
    }


def test_login_rate_limit_blocks_after_five_failures(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    settings.access.allow_cidrs.append("198.51.100.0/24")
    settings.save()
    app = create_app(load_settings(tmp_path, env={}), rpc_client_factory=lambda: FakeAdminRPC())
    client = TestClient(app)
    for _ in range(5):
        assert client.post("/api/auth/login", json={"password": "nope"}).status_code == 401
    blocked = client.post("/api/auth/login", json={"password": PASSWORD})
    assert blocked.status_code == 429
    assert int(blocked.headers["retry-after"]) >= 1

    # A different client IP is not affected by another IP's failures.
    other = TestClient(app, client=("198.51.100.9", 5000))
    assert other.post("/api/auth/login", json={"password": PASSWORD}).status_code == 200


def test_session_and_csrf_are_required_for_writes(tmp_path: Path) -> None:
    fake = FakeAdminRPC()
    client = _client(tmp_path, fake)

    assert client.get("/api/overview").status_code == 401
    csrf = login(client)

    missing = client.post("/api/outbox/replay", json={})
    assert missing.status_code == 403
    assert fake.calls == []

    wrong = client.post(
        "/api/outbox/replay", json={}, headers={"X-CSRF-Token": "wrong"}
    )
    assert wrong.status_code == 403
    assert fake.calls == []

    ok = client.post("/api/outbox/replay", json={}, headers=csrf_headers(csrf))
    assert ok.status_code == 200
    assert fake.last_call("replay") == {"task_ids": None}


def test_expired_session_is_rejected(tmp_path: Path) -> None:
    fake = FakeAdminRPC()
    client = _client(tmp_path, fake)
    login(client)
    token = client.cookies.get(COOKIE)
    session = client.app.state.session_store.get(token)
    assert session is not None
    session.expires_at = 0

    assert client.get("/api/overview").status_code == 401
    assert fake.calls == []


def test_logout_revokes_session_and_clears_cookie(tmp_path: Path) -> None:
    fake = FakeAdminRPC()
    client = _client(tmp_path, fake)
    csrf = login(client)
    token = client.cookies.get(COOKIE)

    response = client.post("/api/auth/logout", headers=csrf_headers(csrf))
    assert response.status_code == 200
    assert response.json() == {"ok": True}
    assert client.app.state.session_store.get(token) is None
    assert client.get("/api/overview").status_code == 401
    assert client.get("/api/auth/me").json()["authenticated"] is False


def test_cookie_is_secure_when_forced_by_environment(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setenv("AMR_ADMIN_COOKIE_SECURE", "1")
    client = _client(tmp_path)
    response = client.post("/api/auth/login", json={"password": PASSWORD})
    assert response.status_code == 200
    assert "Secure" in response.headers["set-cookie"]


def test_session_store_ttl_with_injected_clock() -> None:
    now = [1000.0]
    store = SessionStore(clock=lambda: now[0])
    session = store.create(10, client_ip="127.0.0.1")
    assert store.get(session.token) is session
    now[0] = 1009.9
    assert store.get(session.token) is session
    now[0] = 1010.0
    assert store.get(session.token) is None
    assert len(store) == 0


def test_login_rate_limiter_window_and_reset() -> None:
    now = [0.0]
    limiter = LoginRateLimiter(max_failures=2, window_seconds=10, clock=lambda: now[0])
    limiter.record_failure("ip")
    assert not limiter.is_limited("ip")
    limiter.record_failure("ip")
    assert limiter.is_limited("ip")
    assert limiter.retry_after("ip") == 10
    now[0] = 10.1
    assert not limiter.is_limited("ip")
    limiter.record_failure("ip")
    limiter.reset("ip")
    assert not limiter.is_limited("ip")


def test_healthz_needs_no_session(tmp_path: Path) -> None:
    client = _client(tmp_path)
    response = client.get("/healthz")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}
    assert "password" not in response.text.lower()


def test_secure_cookie_when_tls_enabled(tmp_path: Path) -> None:
    settings = load_settings(tmp_path, env={"AMR_ADMIN_PASSWORD": PASSWORD})
    settings.tls.enabled = True
    settings.save()
    app = create_app(load_settings(tmp_path, env={}), rpc_client_factory=lambda: None)
    client = TestClient(app)
    response = client.post("/api/auth/login", json={"password": PASSWORD})
    assert response.status_code == 200
    assert "Secure" in response.headers["set-cookie"]
