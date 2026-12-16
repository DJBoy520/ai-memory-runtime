"""Dynamic token authenticator backed by the agent registry.

The registry stores SHA-256 digests only.  The authenticator reloads on file
mtime change, so an admin disable/rotate becomes effective without restarting
the HTTPS gateway.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import os
import threading
import time
from pathlib import Path
from typing import Any, Dict, Mapping, Optional, Tuple

from src.interfaces.mcp.remote_auth import TokenIdentity

from .registry_store import TOKEN_HASH_RE, RegistryError, validate_registry

__all__ = ["RegistryTokenAuthenticator"]


class RegistryTokenAuthenticator:
    """Token -> identity provider with mtime-based hot reload.

    ``fallback`` is an optional legacy authenticator used only while the
    registry file does not exist (first boot / migration window).  Once a
    registry exists it is authoritative; an unreadable registry is fail-closed
    after the last known-good snapshot is exhausted.
    """

    def __init__(self, registry_path: str, fallback: Any = None, *, refresh_seconds: float = 0.5) -> None:
        self.path = Path(registry_path)
        self._fallback = fallback
        self._refresh_seconds = max(0.0, float(refresh_seconds))
        self._lock = threading.RLock()
        self._identities: Dict[bytes, TokenIdentity] = {}
        self._mtime_ns: Optional[int] = None
        self._last_check = 0.0
        self._loaded = False
        self._error: Optional[str] = None
        self._reload(force=True)

    def _read_mtime(self) -> Optional[int]:
        try:
            return self.path.stat().st_mtime_ns
        except OSError:
            return None

    def _reload(self, *, force: bool = False) -> None:
        now = time.monotonic()
        if not force and now - self._last_check < self._refresh_seconds:
            return
        self._last_check = now
        mtime = self._read_mtime()
        if mtime is None:
            if self._fallback is not None:
                self._loaded = False
                self._error = None
            return
        if not force and self._loaded and mtime == self._mtime_ns:
            return
        with self._lock:
            try:
                raw = json.loads(self.path.read_text(encoding="utf-8"))
                data = validate_registry(raw)
                identities: Dict[bytes, TokenIdentity] = {}
                for agent_id, entry in data["agents"].items():
                    if not entry.get("enabled"):
                        continue
                    token_hash = entry["token_hash"]
                    if not TOKEN_HASH_RE.fullmatch(token_hash):
                        raise RegistryError("invalid token hash")
                    digest = bytes.fromhex(token_hash.split(":", 1)[1])
                    identities[digest] = TokenIdentity(
                        agent_id=agent_id, tools=tuple(entry["tools"])
                    )
                self._identities = identities
                self._mtime_ns = mtime
                self._loaded = True
                self._error = None
            except Exception as exc:  # keep last known-good if we have one
                self._error = type(exc).__name__
                if not self._loaded:
                    self._identities = {}

    def authenticate(self, token: Any) -> Optional[TokenIdentity]:
        if not isinstance(token, str) or not token:
            return None
        try:
            candidate = hashlib.sha256(token.encode("ascii")).digest()
        except UnicodeError:
            return None
        self._reload()
        with self._lock:
            if not self._loaded:
                if self._fallback is not None:
                    return self._fallback.authenticate(token)
                return None
            matched = None
            for digest, identity in self._identities.items():
                if hmac.compare_digest(candidate, digest):
                    matched = identity
            return matched

    def status(self) -> Dict[str, Any]:
        self._reload(force=True)
        with self._lock:
            return {
                "registry": str(self.path),
                "loaded": self._loaded,
                "agents": len({identity.agent_id for identity in self._identities.values()}),
                "error": self._error,
            }
