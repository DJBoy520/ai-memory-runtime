"""IP/CIDR evaluation and access middleware tests (no daemon/network)."""
from __future__ import annotations

from pathlib import Path

from fastapi.testclient import TestClient

from src.admin.web.access import (
    client_ip,
    is_ip_allowed,
    normalize_ip,
    normalize_network,
    resolve_client_ip,
)
from src.admin.web.app import create_app
from src.admin.web.settings import load_settings
from tests.admin_web_test_utils import make_settings


def test_deny_wins_and_empty_allow_is_unrestricted() -> None:
    assert is_ip_allowed("127.0.0.1", ["127.0.0.1/32"], []) is True
    assert is_ip_allowed("127.0.0.1", ["127.0.0.0/8"], ["127.0.0.1/32"]) is False
    assert is_ip_allowed("198.51.100.7", ["127.0.0.1/32"], []) is False
    assert is_ip_allowed("198.51.100.7", [], []) is True
    assert is_ip_allowed("198.51.100.7", [], ["0.0.0.0/0"]) is False
    assert is_ip_allowed("2001:db8::1", ["2001:db8::/32"], []) is True
    assert is_ip_allowed("not-an-ip", [], []) is False
    assert is_ip_allowed(None, [], []) is False


def test_ipv4_mapped_ipv6_cannot_bypass_rules() -> None:
    assert str(normalize_ip("::ffff:203.0.113.9")) == "203.0.113.9"
    assert str(normalize_network("::ffff:203.0.113.0/120")) == "203.0.113.0/24"
    assert is_ip_allowed("::ffff:203.0.113.9", ["203.0.113.0/24"], []) is True
    assert is_ip_allowed("203.0.113.9", ["::ffff:203.0.113.0/120"], []) is True
    assert is_ip_allowed("203.0.113.9", ["::ffff:203.0.113.0/120"], ["203.0.113.9/32"]) is False


def test_trusted_proxy_chain_is_walked_right_to_left() -> None:
    assert (
        resolve_client_ip(
            "10.0.0.5",
            "203.0.113.9, 10.0.0.4, 10.0.0.5",
            None,
            ["10.0.0.0/8"],
        )
        == "203.0.113.9"
    )
    # Untrusted peer headers are ignored entirely.
    assert (
        resolve_client_ip("198.51.100.1", "203.0.113.9", None, ["10.0.0.0/8"])
        == "198.51.100.1"
    )
    # Invalid spoofed entries are ignored, not trusted.
    assert (
        resolve_client_ip("10.0.0.5", "garbage, 10.0.0.5", None, ["10.0.0.0/8"])
        == "10.0.0.5"
    )
    assert resolve_client_ip(None) == ""
    assert resolve_client_ip("testclient") == "127.0.0.1"


def test_middleware_denies_api_as_json_and_spa_as_text(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    app = create_app(settings)
    client = TestClient(app, client=("198.51.100.7", 12345))

    response = client.get("/api/auth/me")
    assert response.status_code == 403
    assert response.json() == {"detail": "forbidden"}
    assert response.headers["x-content-type-options"] == "nosniff"
    assert response.headers["x-frame-options"] == "DENY"
    assert response.headers["referrer-policy"] == "no-referrer"
    assert "default-src 'self'" in response.headers["content-security-policy"]

    response = client.get("/")
    assert response.status_code == 403
    assert response.text == "Forbidden"
    assert response.headers["content-security-policy"].startswith("default-src 'self'")

    # Health is intentionally reachable before auth/access control.
    assert client.get("/healthz").status_code == 200


def test_middleware_allows_configured_cidr(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    settings.access.allow_cidrs = ["198.51.100.0/24"]
    settings.save()
    app = create_app(load_settings(tmp_path, env={}))
    client = TestClient(app, client=("198.51.100.7", 12345))
    assert client.get("/api/auth/me").status_code == 200


def test_deny_rule_overrides_allow(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    settings.access.allow_cidrs = ["198.51.100.0/24"]
    settings.access.deny_cidrs = ["198.51.100.7/32"]
    settings.save()
    app = create_app(load_settings(tmp_path, env={}))
    client = TestClient(app, client=("198.51.100.7", 12345))
    assert client.get("/api/auth/me").status_code == 403


def test_ipv4_mapped_loopback_allowed(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    settings.access.allow_cidrs = ["::ffff:127.0.0.1/128"]
    settings.save()
    app = create_app(load_settings(tmp_path, env={}))
    client = TestClient(app, client=("127.0.0.1", 12345))
    assert client.get("/api/auth/me").status_code == 200


def test_trusted_proxy_middleware_uses_forwarded_for(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    settings.access.allow_cidrs = ["203.0.113.0/24"]
    settings.access.trusted_proxies = ["127.0.0.1/32"]
    settings.save()
    app = create_app(load_settings(tmp_path, env={}))
    client = TestClient(app, client=("127.0.0.1", 12345))

    assert client.get("/api/auth/me").status_code == 403
    allowed = client.get(
        "/api/auth/me", headers={"X-Forwarded-For": "203.0.113.9"}
    )
    assert allowed.status_code == 200


def test_client_ip_uses_settings_trusted_proxies(tmp_path: Path) -> None:
    from starlette.requests import Request

    settings = make_settings(tmp_path)
    settings.access.trusted_proxies = ["10.0.0.0/8"]
    app = create_app(settings)

    scope = {
        "type": "http",
        "method": "GET",
        "path": "/",
        "headers": [(b"x-forwarded-for", b"203.0.113.9, 10.0.0.4")],
        "client": ("10.0.0.5", 1234),
        "app": app,
    }
    request = Request(scope)
    request.scope["app"] = app
    assert client_ip(request) == "203.0.113.9"
