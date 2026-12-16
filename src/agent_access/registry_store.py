"""Agent registry: the single source of truth for remote/local agent access.

The registry stores only SHA-256 token digests and a short hint, never plaintext
tokens.  The gateway and daemon read it with mtime-based caching so an admin
toggle takes effect on the next request.  Admin/CLI writes are serialized with
flock and use atomic replace.
"""
from __future__ import annotations

import contextlib
import fcntl
import hashlib
import json
import os
import re
import secrets
import tempfile
import time
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple

from src.interfaces.mcp.remote_backend import TOOL_RPC_METHODS

__all__ = [
    "AGENT_ID_RE",
    "DEFAULT_REGISTRY_PATH",
    "RegistryError",
    "TOOL_CATALOG",
    "TEMPLATES",
    "create_agent",
    "delete_agent",
    "ensure_registry",
    "export_registry",
    "generate_token",
    "get_agent",
    "hash_token",
    "import_registry",
    "list_agents",
    "load_registry",
    "migrate_credentials",
    "normalize_agent_id",
    "rotate_token",
    "save_registry",
    "set_enabled",
    "update_agent",
    "validate_token",
]

DEFAULT_REGISTRY_PATH = os.environ.get(
    "AMR_AGENT_REGISTRY_FILE", "data/agents/registry.json"
)
AGENT_ID_RE = re.compile(r"[a-z][a-z0-9_-]{0,63}\Z")
TOKEN_HASH_RE = re.compile(r"sha256:[0-9a-f]{64}\Z")
_TOKEN_MIN_LENGTH = 32
_FORBIDDEN_AGENT_IDS = {"system", "admin"}
TOOL_CATALOG = tuple(sorted(TOOL_RPC_METHODS))

# Tool sets are suggestions, never a security boundary by themselves.  The
# gateway still enforces the exact list stored per agent.
TEMPLATES: Dict[str, Dict[str, Any]] = {
    "readonly": {
        "label": "只读检索",
        "tools": ["memory_search", "memory_get", "memory_history"],
    },
    "readwrite": {
        "label": "读写记忆",
        "tools": ["memory_search", "memory_get", "memory_history", "memory_create", "memory_update"],
    },
    "claude_code": {
        "label": "Claude Code",
        "tools": [
            "memory_search", "memory_create", "memory_ingest_session",
            "memory_update", "memory_update_status", "memory_delete",
            "memory_get", "memory_history",
        ],
    },
    "codex": {
        "label": "Codex",
        "tools": ["memory_search", "memory_create", "memory_ingest_session"],
    },
    "dsh": {
        "label": "DeepSeek Harness",
        "tools": [
            "memory_search", "memory_create", "memory_get", "memory_update",
            "memory_update_status", "memory_delete", "memory_history",
            "memory_ingest_session", "memory_candidates",
            "memory_approve_candidate", "session_checkpoint",
            "session_get_handoff", "memory_record",
        ],
    },
    "full": {"label": "全部工具", "tools": list(TOOL_CATALOG)},
}


class RegistryError(ValueError):
    """Invalid registry content or an unsafe filesystem operation."""


# ---------------------------------------------------------------------------
# validation helpers
# ---------------------------------------------------------------------------
def normalize_agent_id(value: Any) -> str:
    if not isinstance(value, str):
        raise RegistryError("agent_id must be a string")
    value = value.strip().lower()
    if not AGENT_ID_RE.fullmatch(value):
        raise RegistryError("agent_id must match [a-z][a-z0-9_-]{0,63}")
    if value in _FORBIDDEN_AGENT_IDS:
        raise RegistryError("agent_id is reserved")
    return value


def validate_token(token: Any) -> str:
    if not isinstance(token, str) or len(token) < _TOKEN_MIN_LENGTH:
        raise RegistryError(f"token must be at least {_TOKEN_MIN_LENGTH} characters")
    try:
        token.encode("ascii")
    except UnicodeEncodeError:
        raise RegistryError("token must be ASCII") from None
    if any(not c.isprintable() or c.isspace() for c in token):
        raise RegistryError("token must not contain whitespace or control characters")
    return token


def generate_token() -> str:
    return secrets.token_urlsafe(32)


def hash_token(token: str) -> str:
    validate_token(token)
    return "sha256:" + hashlib.sha256(token.encode("ascii")).hexdigest()


def _validate_tools(value: Any) -> List[str]:
    if isinstance(value, (str, bytes)) or not isinstance(value, (list, tuple)):
        raise RegistryError("tools must be a non-empty list")
    tools: List[str] = []
    for item in value:
        if not isinstance(item, str) or item not in TOOL_RPC_METHODS:
            raise RegistryError("tools contains an unknown tool")
        if item in tools:
            raise RegistryError("tools contains a duplicate")
        tools.append(item)
    if not tools:
        raise RegistryError("tools must not be empty")
    return tools


def _validate_agent(agent_id: str, entry: Any) -> Dict[str, Any]:
    agent_id = normalize_agent_id(agent_id)
    if not isinstance(entry, Mapping):
        raise RegistryError("agent entry must be an object")
    token_hash = entry.get("token_hash")
    if not isinstance(token_hash, str) or not TOKEN_HASH_RE.fullmatch(token_hash):
        raise RegistryError("agent token_hash is invalid")
    hint = entry.get("token_hint", "")
    if hint is None:
        hint = ""
    if not isinstance(hint, str) or len(hint) > 8:
        raise RegistryError("agent token_hint is invalid")
    enabled = entry.get("enabled")
    if type(enabled) is not bool:
        raise RegistryError("agent enabled must be boolean")
    display_name = entry.get("display_name", agent_id)
    if not isinstance(display_name, str) or not display_name.strip() or len(display_name) > 80:
        raise RegistryError("agent display_name is invalid")
    created_at = entry.get("created_at", int(time.time()))
    updated_at = entry.get("updated_at", created_at)
    if type(created_at) is not int or type(updated_at) is not int:
        raise RegistryError("agent timestamps must be integers")
    return {
        "display_name": display_name.strip(),
        "enabled": enabled,
        "tools": _validate_tools(entry.get("tools")),
        "token_hash": token_hash,
        "token_hint": hint,
        "created_at": created_at,
        "updated_at": updated_at,
    }


def validate_registry(data: Any) -> Dict[str, Any]:
    if not isinstance(data, Mapping):
        raise RegistryError("registry must be an object")
    if data.get("version") != 1:
        raise RegistryError("unsupported registry version")
    raw_agents = data.get("agents")
    if not isinstance(raw_agents, Mapping):
        raise RegistryError("registry agents must be an object")
    agents: Dict[str, Dict[str, Any]] = {}
    hashes = set()
    for agent_id, entry in raw_agents.items():
        validated = _validate_agent(str(agent_id), entry)
        if validated["token_hash"] in hashes:
            raise RegistryError("duplicate token hash")
        hashes.add(validated["token_hash"])
        agents[str(agent_id).strip().lower()] = validated
    result = {"version": 1, "agents": agents}
    if "updated_at" in data:
        if type(data["updated_at"]) is not int:
            raise RegistryError("registry updated_at must be an integer")
        result["updated_at"] = data["updated_at"]
    return result


def _public_agent(agent_id: str, entry: Mapping[str, Any]) -> Dict[str, Any]:
    return {
        "agent_id": agent_id,
        "display_name": entry.get("display_name", agent_id),
        "enabled": bool(entry.get("enabled")),
        "tools": list(entry.get("tools", [])),
        "tool_count": len(entry.get("tools", [])),
        "token_configured": True,
        "token_hint": entry.get("token_hint", ""),
        "created_at": entry.get("created_at"),
        "updated_at": entry.get("updated_at"),
    }


# ---------------------------------------------------------------------------
# filesystem / locking
# ---------------------------------------------------------------------------
def _path(value: Optional[os.PathLike | str] = None) -> Path:
    return Path(value or os.environ.get("AMR_AGENT_REGISTRY_FILE") or DEFAULT_REGISTRY_PATH)


def _ensure_private_dir(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(path, 0o700)
    except OSError:
        pass


def _is_safe_file(path: Path) -> bool:
    st = path.lstat()
    return (
        not path.is_symlink()
        and os.path.isfile(path)
        and st.st_mode & 0o077 == 0
    )


def load_registry(path: Optional[os.PathLike | str] = None, *, required: bool = True) -> Optional[Dict[str, Any]]:
    target = _path(path)
    try:
        if target.is_symlink():
            raise RegistryError("registry must not be a symlink")
        if not target.exists():
            if required:
                raise RegistryError("registry file not found")
            return None
        if not _is_safe_file(target):
            raise RegistryError("registry file must be a private regular file (0600)")
        data = json.loads(target.read_text(encoding="utf-8"))
        return validate_registry(data)
    except RegistryError:
        raise
    except (OSError, UnicodeError, ValueError, TypeError) as exc:
        raise RegistryError("registry file is invalid") from exc


@contextlib.contextmanager
def _locked(target: Path):
    _ensure_private_dir(target.parent)
    lock_path = target.parent / "registry.lock"
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0), 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def save_registry(data: Mapping[str, Any], path: Optional[os.PathLike | str] = None) -> None:
    target = _path(path)
    _ensure_private_dir(target.parent)
    validated = validate_registry(data)
    validated["updated_at"] = int(time.time())
    fd, tmp = tempfile.mkstemp(prefix=".registry-", dir=str(target.parent))
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(validated, handle, ensure_ascii=False, indent=2, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, target)
        dfd = os.open(target.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(dfd)
        finally:
            os.close(dfd)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def _mutate(path: Optional[os.PathLike | str], fn):
    target = _path(path)
    with _locked(target):
        current = load_registry(target, required=False) or {"version": 1, "agents": {}}
        result = fn(current)
        save_registry(current, target)
        return result


def migrate_credentials(
    credentials_path: os.PathLike | str,
    registry_path: Optional[os.PathLike | str] = None,
) -> Dict[str, Any]:
    """One-time migration from legacy plaintext credentials.json to hashes."""
    source = Path(credentials_path)
    try:
        if not _is_safe_file(source):
            raise RegistryError("credentials file must be a private regular file")
        raw = json.loads(source.read_text(encoding="utf-8"))
    except RegistryError:
        raise
    except (OSError, ValueError, TypeError) as exc:
        raise RegistryError("credentials file is invalid") from exc
    if not isinstance(raw, Mapping) or not raw:
        raise RegistryError("credentials file must contain at least one entry")
    agents: Dict[str, Dict[str, Any]] = {}
    now = int(time.time())
    for token, entry in raw.items():
        if not isinstance(entry, Mapping):
            raise RegistryError("credentials entry must be an object")
        agent_id = normalize_agent_id(entry.get("agent_id"))
        if agent_id in agents:
            raise RegistryError("multiple credentials for one agent are not supported")
        token = validate_token(token)
        agents[agent_id] = {
            "display_name": agent_id,
            "enabled": True,
            "tools": _validate_tools(entry.get("tools")),
            "token_hash": hash_token(token),
            "token_hint": token[-4:],
            "created_at": now,
            "updated_at": now,
        }
    data = {"version": 1, "agents": agents, "updated_at": now}
    save_registry(data, registry_path)
    return list_agents(registry_path)


def ensure_registry(
    registry_path: Optional[os.PathLike | str] = None,
    credentials_path: Optional[os.PathLike | str] = None,
) -> Tuple[Dict[str, Any], bool]:
    target = _path(registry_path)
    if target.exists():
        return load_registry(target), False
    if credentials_path and Path(credentials_path).exists():
        return {"agents": migrate_credentials(credentials_path, target)}, True
    empty = {"version": 1, "agents": {}, "updated_at": int(time.time())}
    save_registry(empty, target)
    return {"agents": []}, True


# ---------------------------------------------------------------------------
# CRUD
# ---------------------------------------------------------------------------
def list_agents(path: Optional[os.PathLike | str] = None) -> List[Dict[str, Any]]:
    data = load_registry(path)
    agents = data.get("agents", {})
    return [_public_agent(agent_id, agents[agent_id]) for agent_id in sorted(agents)]


def get_agent(agent_id: str, path: Optional[os.PathLike | str] = None) -> Dict[str, Any]:
    agent_id = normalize_agent_id(agent_id)
    data = load_registry(path)
    entry = data.get("agents", {}).get(agent_id)
    if entry is None:
        raise RegistryError("agent not found")
    return _public_agent(agent_id, entry)


def create_agent(
    agent_id: str,
    tools: Iterable[str],
    *,
    display_name: Optional[str] = None,
    enabled: bool = True,
    token: Optional[str] = None,
    path: Optional[os.PathLike | str] = None,
) -> Tuple[Dict[str, Any], str]:
    agent_id = normalize_agent_id(agent_id)
    tool_list = _validate_tools(list(tools))
    if type(enabled) is not bool:
        raise RegistryError("enabled must be boolean")
    plain_token = validate_token(token) if token else generate_token()
    now = int(time.time())
    entry = {
        "display_name": (display_name or agent_id).strip(),
        "enabled": enabled,
        "tools": tool_list,
        "token_hash": hash_token(plain_token),
        "token_hint": plain_token[-4:],
        "created_at": now,
        "updated_at": now,
    }
    if not entry["display_name"] or len(entry["display_name"]) > 80:
        raise RegistryError("display_name is invalid")

    def apply(data):
        if agent_id in data["agents"]:
            raise RegistryError("agent already exists")
        data["agents"][agent_id] = entry
        return _public_agent(agent_id, entry)

    public = _mutate(path, apply)
    return public, plain_token


def update_agent(
    agent_id: str,
    *,
    display_name: Optional[str] = None,
    tools: Optional[Iterable[str]] = None,
    enabled: Optional[bool] = None,
    token: Optional[str] = None,
    path: Optional[os.PathLike | str] = None,
) -> Dict[str, Any]:
    agent_id = normalize_agent_id(agent_id)

    def apply(data):
        entry = data["agents"].get(agent_id)
        if entry is None:
            raise RegistryError("agent not found")
        if display_name is not None:
            name = display_name.strip()
            if not name or len(name) > 80:
                raise RegistryError("display_name is invalid")
            entry["display_name"] = name
        if tools is not None:
            entry["tools"] = _validate_tools(list(tools))
        if enabled is not None:
            if type(enabled) is not bool:
                raise RegistryError("enabled must be boolean")
            entry["enabled"] = enabled
        if token is not None:
            plain = validate_token(token)
            entry["token_hash"] = hash_token(plain)
            entry["token_hint"] = plain[-4:]
        entry["updated_at"] = int(time.time())
        return _public_agent(agent_id, entry)

    return _mutate(path, apply)


def set_enabled(agent_id: str, enabled: bool, path: Optional[os.PathLike | str] = None) -> Dict[str, Any]:
    return update_agent(agent_id, enabled=enabled, path=path)


def rotate_token(agent_id: str, path: Optional[os.PathLike | str] = None) -> Tuple[Dict[str, Any], str]:
    agent_id = normalize_agent_id(agent_id)
    plain = generate_token()

    def apply(data):
        entry = data["agents"].get(agent_id)
        if entry is None:
            raise RegistryError("agent not found")
        entry["token_hash"] = hash_token(plain)
        entry["token_hint"] = plain[-4:]
        entry["updated_at"] = int(time.time())
        return _public_agent(agent_id, entry)

    return _mutate(path, apply), plain


def delete_agent(agent_id: str, path: Optional[os.PathLike | str] = None) -> Dict[str, Any]:
    agent_id = normalize_agent_id(agent_id)

    def apply(data):
        entry = data["agents"].pop(agent_id, None)
        if entry is None:
            raise RegistryError("agent not found")
        return _public_agent(agent_id, entry)

    return _mutate(path, apply)


def export_registry(path: Optional[os.PathLike | str] = None) -> Dict[str, Any]:
    data = load_registry(path)
    agents = {
        agent_id: {
            "display_name": entry["display_name"],
            "enabled": entry["enabled"],
            "tools": list(entry["tools"]),
            # Hash, not the token: supports backup/restore without exposing a
            # usable credential. Treat the export file as sensitive.
            "token_hash": entry["token_hash"],
            "token_hint": entry["token_hint"],
            "created_at": entry["created_at"],
            "updated_at": entry["updated_at"],
        }
        for agent_id, entry in data["agents"].items()
    }
    return {"version": 1, "agents": agents}


def import_registry(payload: Mapping[str, Any], path: Optional[os.PathLike | str] = None) -> Dict[str, Any]:
    raw_agents = payload.get("agents") if isinstance(payload, Mapping) else None
    if not isinstance(raw_agents, Mapping):
        raise RegistryError("import payload must contain an agents object")
    created = 0
    updated = 0
    for raw_id, raw_entry in raw_agents.items():
        if not isinstance(raw_entry, Mapping):
            raise RegistryError("agent entry must be an object")
        agent_id = normalize_agent_id(raw_id)
        tools = _validate_tools(raw_entry.get("tools"))
        display_name = raw_entry.get("display_name", agent_id)
        enabled = raw_entry.get("enabled", True)
        token = raw_entry.get("token")
        token_hash = raw_entry.get("token_hash")
        if token is not None:
            plain = validate_token(token)
            hashed = hash_token(plain)
            hint = plain[-4:]
        elif isinstance(token_hash, str):
            if not TOKEN_HASH_RE.fullmatch(token_hash):
                raise RegistryError("import token_hash is invalid")
            hashed = token_hash
            hint = str(raw_entry.get("token_hint", ""))[:8]
        else:
            raise RegistryError("import agent requires token or token_hash")

        def apply(data, agent_id=agent_id, tools=tools, display_name=display_name, enabled=enabled, hashed=hashed, hint=hint):
            now = int(time.time())
            existing = data["agents"].get(agent_id)
            if existing is None:
                data["agents"][agent_id] = {
                    "display_name": display_name,
                    "enabled": enabled,
                    "tools": tools,
                    "token_hash": hashed,
                    "token_hint": hint,
                    "created_at": now,
                    "updated_at": now,
                }
                return 1
            existing.update({
                "display_name": display_name,
                "enabled": enabled,
                "tools": tools,
                "token_hash": hashed,
                "token_hint": hint,
                "updated_at": now,
            })
            return 0

        created += _mutate(path, apply)
    # updated is approximated by re-reading the registry count difference.
    return {"created": created, "total": len(load_registry(path)["agents"])}


# ---------------------------------------------------------------------------
# hot-path view used by daemon authorization
# ---------------------------------------------------------------------------
import threading

_VIEW_LOCK = threading.RLock()
_VIEW_CACHE: Dict[str, Any] = {"path": None, "mtime": None, "ids": None, "checked": 0.0}


def enabled_agent_ids(path: Optional[os.PathLike | str] = None) -> Optional[frozenset[str]]:
    """Return enabled ids with a short mtime cache; ``None`` if no usable file.

    A missing registry returns ``None`` so the caller can fall back to legacy
    credentials.  An invalid registry keeps the last known-good set; if no set
    has ever loaded, it returns an empty frozenset (fail closed).
    """
    target = _path(path)
    now = time.monotonic()
    with _VIEW_LOCK:
        if (
            _VIEW_CACHE["path"] == str(target)
            and now - _VIEW_CACHE["checked"] < 0.25
        ):
            return _VIEW_CACHE["ids"]
        _VIEW_CACHE["checked"] = now
        try:
            mtime = target.stat().st_mtime_ns
        except OSError:
            _VIEW_CACHE.update({"path": str(target), "mtime": None, "ids": None})
            return None
        if _VIEW_CACHE["path"] == str(target) and _VIEW_CACHE["mtime"] == mtime and _VIEW_CACHE["ids"] is not None:
            return _VIEW_CACHE["ids"]
        try:
            data = load_registry(target)
            ids = frozenset(
                agent_id for agent_id, entry in data["agents"].items() if entry["enabled"]
            )
            _VIEW_CACHE.update({"path": str(target), "mtime": mtime, "ids": ids})
            return ids
        except RegistryError:
            if _VIEW_CACHE["path"] == str(target) and _VIEW_CACHE["ids"] is not None:
                return _VIEW_CACHE["ids"]
            return frozenset()
