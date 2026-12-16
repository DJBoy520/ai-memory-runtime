"""Session, CSRF and login rate-limit primitives for the admin console.

Sessions live in process memory only: the console is a sidecar with a single
administrator account, so a restart invalidates every session.  Tokens are
opaque random values, cookies are ``HttpOnly``/``SameSite=Strict`` and CSRF
tokens are compared in constant time.
"""
from __future__ import annotations

import hmac
import os
import secrets
import threading
import time
from dataclasses import dataclass
from typing import Any, Callable, Optional

from fastapi import Depends, HTTPException, Request, Response, status

__all__ = [
    "LOGIN_MAX_FAILURES",
    "LOGIN_WINDOW_SECONDS",
    "SESSION_COOKIE",
    "LoginRateLimiter",
    "Session",
    "SessionStore",
    "clear_session_cookie",
    "cookie_secure",
    "get_session_from_request",
    "require_csrf",
    "require_session",
    "set_session_cookie",
]

SESSION_COOKIE = "amr_admin_session"
LOGIN_MAX_FAILURES = 5
LOGIN_WINDOW_SECONDS = 300


@dataclass
class Session:
    token: str
    csrf_token: str
    created_at: float
    expires_at: float
    client_ip: str = ""

    @property
    def expired(self) -> bool:
        return time.time() >= self.expires_at


class SessionStore:
    """Thread-safe in-memory session table with absolute TTL expiry."""

    def __init__(self, clock: Optional[Callable[[], float]] = None) -> None:
        self._clock = clock
        self._sessions: dict[str, Session] = {}
        self._lock = threading.RLock()

    def _now(self) -> float:
        return self._clock() if self._clock is not None else time.time()

    def create(self, ttl_seconds: int, client_ip: str = "") -> Session:
        if isinstance(ttl_seconds, bool) or not isinstance(ttl_seconds, int) or ttl_seconds <= 0:
            raise ValueError("session TTL must be a positive integer")
        now = self._now()
        session = Session(
            token=secrets.token_urlsafe(32),
            csrf_token=secrets.token_urlsafe(32),
            created_at=now,
            expires_at=now + ttl_seconds,
            client_ip=client_ip,
        )
        with self._lock:
            self._purge_locked(now)
            self._sessions[session.token] = session
        return session

    def get(self, token: Optional[str]) -> Optional[Session]:
        if not token or not isinstance(token, str):
            return None
        now = self._now()
        with self._lock:
            session = self._sessions.get(token)
            if session is None:
                return None
            if now >= session.expires_at:
                self._sessions.pop(token, None)
                return None
            return session

    def revoke(self, token: Optional[str]) -> None:
        if not token:
            return
        with self._lock:
            self._sessions.pop(token, None)

    def revoke_all_except(self, keep_token: Optional[str] = None) -> None:
        with self._lock:
            for token in list(self._sessions):
                if token != keep_token:
                    self._sessions.pop(token, None)

    def clear(self) -> None:
        with self._lock:
            self._sessions.clear()

    def purge_expired(self) -> int:
        now = self._now()
        with self._lock:
            return self._purge_locked(now)

    def _purge_locked(self, now: float) -> int:
        expired = [token for token, session in self._sessions.items() if now >= session.expires_at]
        for token in expired:
            self._sessions.pop(token, None)
        return len(expired)

    def __len__(self) -> int:
        with self._lock:
            return len(self._sessions)


class LoginRateLimiter:
    """Sliding-window failed-login limiter keyed by client IP."""

    def __init__(
        self,
        max_failures: int = LOGIN_MAX_FAILURES,
        window_seconds: int = LOGIN_WINDOW_SECONDS,
        clock: Optional[Callable[[], float]] = None,
    ) -> None:
        if isinstance(max_failures, bool) or not isinstance(max_failures, int) or max_failures <= 0:
            raise ValueError("max_failures must be a positive integer")
        if isinstance(window_seconds, bool) or not isinstance(window_seconds, int) or window_seconds <= 0:
            raise ValueError("window_seconds must be a positive integer")
        self.max_failures = max_failures
        self.window_seconds = window_seconds
        self._clock = clock
        self._failures: dict[str, list[float]] = {}
        self._lock = threading.RLock()

    def _now(self) -> float:
        return self._clock() if self._clock is not None else time.time()

    def _prune(self, key: str, now: float) -> list[float]:
        cutoff = now - self.window_seconds
        recent = [stamp for stamp in self._failures.get(key, []) if stamp > cutoff]
        if recent:
            self._failures[key] = recent
        else:
            self._failures.pop(key, None)
        return recent

    def is_limited(self, key: str) -> bool:
        now = self._now()
        with self._lock:
            return len(self._prune(key, now)) >= self.max_failures

    def record_failure(self, key: str) -> None:
        now = self._now()
        with self._lock:
            recent = self._prune(key, now)
            recent.append(now)
            self._failures[key] = recent

    def reset(self, key: str) -> None:
        with self._lock:
            self._failures.pop(key, None)

    def retry_after(self, key: str) -> int:
        now = self._now()
        with self._lock:
            recent = self._prune(key, now)
            if not recent:
                return 0
            oldest = min(recent)
        return max(1, int(oldest + self.window_seconds - now + 0.999))

    def clear(self) -> None:
        with self._lock:
            self._failures.clear()


def cookie_secure(request: Request, settings: Any) -> bool:
    """Cookies are Secure on TLS or when explicitly forced by environment."""
    if request.url.scheme == "https":
        return True
    if bool(getattr(getattr(settings, "tls", None), "enabled", False)):
        return True
    for name in ("AMR_ADMIN_COOKIE_SECURE", "AMR_ADMIN_TLS_ENABLED"):
        value = os.environ.get(name, "")
        if value.strip().lower() in {"1", "true", "yes", "on"}:
            return True
    return False


def set_session_cookie(
    response: Response,
    token: str,
    *,
    secure: bool,
    max_age: int,
    cookie_name: str = SESSION_COOKIE,
) -> None:
    response.set_cookie(
        key=cookie_name,
        value=token,
        max_age=max_age,
        path="/",
        httponly=True,
        samesite="Strict",
        secure=bool(secure),
    )


def clear_session_cookie(
    response: Response,
    *,
    secure: bool,
    cookie_name: str = SESSION_COOKIE,
) -> None:
    response.delete_cookie(
        key=cookie_name,
        path="/",
        httponly=True,
        samesite="Strict",
        secure=bool(secure),
    )


def get_session_from_request(request: Request) -> Optional[Session]:
    token = request.cookies.get(SESSION_COOKIE)
    store: Optional[SessionStore] = getattr(request.app.state, "session_store", None)
    if store is None:
        return None
    return store.get(token)


def _unauthorized(detail: str = "authentication required") -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail=detail,
        headers={"WWW-Authenticate": "Session"},
    )


async def require_session(request: Request) -> Session:
    """FastAPI dependency: require a valid server-side session cookie."""
    session = get_session_from_request(request)
    if session is None:
        raise _unauthorized()
    request.state.session = session
    return session


async def require_csrf(
    request: Request, session: Session = Depends(require_session)
) -> Session:
    """FastAPI dependency: require session plus matching ``X-CSRF-Token``."""
    provided = request.headers.get("x-csrf-token")
    if not provided or not isinstance(provided, str):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN, detail="invalid csrf token"
        )
    try:
        valid = hmac.compare_digest(provided, session.csrf_token)
    except TypeError:
        valid = False
    if not valid:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN, detail="invalid csrf token"
        )
    return session
