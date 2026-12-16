"""``python -m src.admin.web`` entry point for the admin console.

Startup is fail-closed:

* no configured password hash -> exit 1;
* TLS enabled but certificate/key missing, mismatched or expired -> exit 2;
* bind address and port come from ``AMR_ADMIN_HOST`` / ``AMR_ADMIN_PORT``.

The process never restarts itself.  TLS changes made through the UI are
reported as ``restart_required`` and take effect on the next manual restart.
"""
from __future__ import annotations

import os
import ssl
import sys
from pathlib import Path
from typing import Any

import uvicorn

from .app import create_app
from src.agent_access.registry_store import RegistryError, ensure_registry

from .settings import (
    AdminSettings,
    AdminSettingsError,
    CertificateValidationError,
    load_settings,
    validate_certificate_material,
)

__all__ = ["build_tls_options", "main"]

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8080


def _env_port(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        value = int(raw)
    except (TypeError, ValueError):
        raise AdminSettingsError(f"{name} must be an integer") from None
    if not 1 <= value <= 65535:
        raise AdminSettingsError(f"{name} must be between 1 and 65535")
    return value


def _read_pem(path: str, label: str) -> bytes:
    try:
        return Path(path).read_bytes()
    except OSError:
        raise AdminSettingsError(f"{label} could not be read") from None


def build_tls_options(settings: AdminSettings) -> dict[str, Any]:
    """Return uvicorn TLS keyword arguments, validating material first."""
    tls = settings.tls
    if not tls.enabled:
        return {}
    if not tls.cert_file or not tls.key_file:
        raise AdminSettingsError("TLS is enabled but cert_file/key_file are not configured")

    cert_pem = _read_pem(tls.cert_file, "TLS certificate")
    key_pem = _read_pem(tls.key_file, "TLS private key")
    client_ca_pem = None
    if tls.client_ca_file:
        client_ca_pem = _read_pem(tls.client_ca_file, "TLS client CA")

    try:
        validate_certificate_material(
            cert_pem,
            key_pem,
            client_ca_pem,
            require_client_cert=tls.require_client_cert,
        )
    except CertificateValidationError as exc:
        raise AdminSettingsError(f"invalid TLS material: {exc}") from None

    options: dict[str, Any] = {
        "ssl_certfile": tls.cert_file,
        "ssl_keyfile": tls.key_file,
    }
    if tls.client_ca_file:
        options["ssl_ca_certs"] = tls.client_ca_file
        options["ssl_cert_reqs"] = (
            ssl.CERT_REQUIRED if tls.require_client_cert else ssl.CERT_NONE
        )
    elif tls.require_client_cert:
        raise AdminSettingsError(
            "TLS client certificate verification requires a client CA file"
        )
    return options


def _check_password_hash(settings: AdminSettings) -> None:
    value = settings.auth.password_hash
    if not value:
        raise AdminSettingsError("no admin password configured")
    parts = value.split("$")
    if len(parts) != 6 or parts[0] != "scrypt":
        raise AdminSettingsError("admin password hash is not a valid scrypt hash")


def main() -> int:
    try:
        settings = load_settings()
        _check_password_hash(settings)
        host = os.environ.get("AMR_ADMIN_HOST") or DEFAULT_HOST
        port = _env_port("AMR_ADMIN_PORT", DEFAULT_PORT)
        tls_options = build_tls_options(settings)
    except AdminSettingsError as exc:
        sys.stderr.write(f"amr-admin: {exc}; refusing to start\n")
        return 1 if "password" in str(exc).lower() else 2
    except (OSError, ValueError) as exc:
        sys.stderr.write(f"amr-admin: configuration error ({type(exc).__name__}); refusing to start\n")
        return 2

    try:
        ensure_registry(
            os.environ.get("AMR_AGENT_REGISTRY_FILE"),
            os.environ.get("AMR_AGENT_CREDENTIALS_FILE"),
        )
    except RegistryError as exc:
        # Do not take down the console: the agent page will report the bad
        # registry, and the operator can repair it with the CLI.
        sys.stderr.write(f"amr-admin: agent registry initialization warning: {exc}\n")

    app = create_app(settings)
    uvicorn.run(
        app,
        host=host,
        port=port,
        proxy_headers=False,  # trust is handled explicitly via trusted_proxies
        server_header=False,
        access_log=True,
        **tls_options,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
