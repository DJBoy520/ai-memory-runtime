"""Startup entry-point tests: fail closed and TLS argument construction."""
from __future__ import annotations

import os
import ssl
from pathlib import Path

import pytest

from src.admin.web import __main__ as entrypoint
from src.admin.web.settings import AdminSettingsError, load_settings
from tests.admin_web_test_utils import (
    PASSWORD,
    default_san,
    make_certificate,
    make_key,
    pem_certificate,
    pem_key,
)

_PASSWORD_ENV = (
    "AMR_ADMIN_PASSWORD",
    "AMR_ADMIN_PASSWORD_FILE",
    "AMR_ADMIN_TLS_ENABLED",
    "AMR_ADMIN_TLS_CERT_FILE",
    "AMR_ADMIN_TLS_KEY_FILE",
    "AMR_ADMIN_TLS_CLIENT_CA_FILE",
    "AMR_ADMIN_TLS_REQUIRE_CLIENT_CERT",
    "AMR_ADMIN_HOST",
    "AMR_ADMIN_PORT",
)


def _clear_admin_env(monkeypatch, data_dir: Path) -> None:
    for name in _PASSWORD_ENV:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("AMR_ADMIN_DATA_DIR", str(data_dir))


def test_main_fails_closed_without_password(tmp_path: Path, monkeypatch) -> None:
    _clear_admin_env(monkeypatch, tmp_path)
    called = []
    monkeypatch.setattr(entrypoint.uvicorn, "run", lambda *a, **k: called.append((a, k)))

    assert entrypoint.main() == 1
    assert called == []


def test_main_runs_plain_http_without_tls(tmp_path: Path, monkeypatch) -> None:
    _clear_admin_env(monkeypatch, tmp_path)
    monkeypatch.setenv("AMR_ADMIN_PASSWORD", PASSWORD)
    monkeypatch.setenv("AMR_ADMIN_HOST", "127.0.0.1")
    monkeypatch.setenv("AMR_ADMIN_PORT", "18080")
    called = {}

    def fake_run(app, **kwargs):
        called["app"] = app
        called.update(kwargs)

    monkeypatch.setattr(entrypoint.uvicorn, "run", fake_run)

    assert entrypoint.main() == 0
    assert called["host"] == "127.0.0.1"
    assert called["port"] == 18080
    assert called["proxy_headers"] is False
    assert "ssl_certfile" not in called


def test_build_tls_options_and_main_kwargs(tmp_path: Path, monkeypatch) -> None:
    _clear_admin_env(monkeypatch, tmp_path)
    key = make_key()
    cert = make_certificate(key, san=default_san())
    ca_key = make_key()
    ca_cert = make_certificate(ca_key, common_name="client-ca", ca=True)

    cert_file = tmp_path / "server.crt"
    key_file = tmp_path / "server.key"
    ca_file = tmp_path / "client-ca.crt"
    cert_file.write_text(pem_certificate(cert), encoding="ascii")
    key_file.write_text(pem_key(key), encoding="ascii")
    ca_file.write_text(pem_certificate(ca_cert), encoding="ascii")

    monkeypatch.setenv("AMR_ADMIN_PASSWORD", PASSWORD)
    monkeypatch.setenv("AMR_ADMIN_TLS_ENABLED", "1")
    monkeypatch.setenv("AMR_ADMIN_TLS_CERT_FILE", str(cert_file))
    monkeypatch.setenv("AMR_ADMIN_TLS_KEY_FILE", str(key_file))
    monkeypatch.setenv("AMR_ADMIN_TLS_CLIENT_CA_FILE", str(ca_file))
    monkeypatch.setenv("AMR_ADMIN_TLS_REQUIRE_CLIENT_CERT", "1")
    monkeypatch.setenv("AMR_ADMIN_PORT", "18444")

    settings = load_settings(env=dict(os.environ))
    options = entrypoint.build_tls_options(settings)
    assert options["ssl_certfile"] == str(cert_file)
    assert options["ssl_keyfile"] == str(key_file)
    assert options["ssl_ca_certs"] == str(ca_file)
    assert options["ssl_cert_reqs"] == ssl.CERT_REQUIRED

    called = {}

    def fake_run(app, **kwargs):
        called.update(kwargs)

    monkeypatch.setattr(entrypoint.uvicorn, "run", fake_run)
    assert entrypoint.main() == 0
    assert called["ssl_cert_reqs"] == ssl.CERT_REQUIRED
    assert called["ssl_ca_certs"] == str(ca_file)


def test_build_tls_options_rejects_mismatched_key(tmp_path: Path) -> None:
    settings = load_settings(
        tmp_path, env={"AMR_ADMIN_PASSWORD": PASSWORD}
    )
    key = make_key()
    other_key = make_key()
    cert = make_certificate(key, san=default_san())
    cert_file = tmp_path / "server.crt"
    key_file = tmp_path / "server.key"
    cert_file.write_text(pem_certificate(cert), encoding="ascii")
    key_file.write_text(pem_key(other_key), encoding="ascii")
    settings.tls.enabled = True
    settings.tls.cert_file = str(cert_file)
    settings.tls.key_file = str(key_file)
    with pytest.raises(AdminSettingsError):
        entrypoint.build_tls_options(settings)
