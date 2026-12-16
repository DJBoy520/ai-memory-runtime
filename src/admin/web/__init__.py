"""AMR admin console (FastAPI sidecar).

Public entry points:
    create_app(...)          build the ASGI application (tests use fakes)
    load_settings(...)       load/bootstrap ``$AMR_ADMIN_DATA_DIR/admin.json``
    AdminSettings            validated settings model
"""
from __future__ import annotations

from .app import ADMIN_ACTOR, SECURITY_HEADERS, create_app
from .auth import (
    LoginRateLimiter,
    Session,
    SessionStore,
    require_csrf,
    require_session,
)
from .settings import (
    AdminSettings,
    AdminSettingsError,
    AccessSettings,
    AuthSettings,
    CertificateValidationError,
    TLSSettings,
    hash_password,
    load_settings,
    validate_certificate_material,
    verify_password,
)

__all__ = [
    "ADMIN_ACTOR",
    "SECURITY_HEADERS",
    "AccessSettings",
    "AdminSettings",
    "AdminSettingsError",
    "AuthSettings",
    "CertificateValidationError",
    "LoginRateLimiter",
    "Session",
    "SessionStore",
    "TLSSettings",
    "create_app",
    "hash_password",
    "load_settings",
    "require_csrf",
    "require_session",
    "validate_certificate_material",
    "verify_password",
]
