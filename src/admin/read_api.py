"""Read-only data access for the admin console (daemon side).

Every function in this module is intentionally synchronous and side-effect
free: it only takes ``SessionStore._lock`` and issues parameterized ``SELECT``
statements through the long-lived SQLite connection.  The admin web console
must never open the database directly, so this module is the single read
surface behind :meth:`src.main.AMRApplication.dispatch_admin_rpc`.

The two mutating admin helpers live elsewhere: memory writes reuse
``MemoryService`` and candidate review lives in ``candidate_review``.
"""
from __future__ import annotations

import json
import os
import sys
import time
from typing import Any, Dict, List, Optional
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from src.service.memory_status import CANONICAL_STATUSES, normalize_status
from src.version import get_version

# List snippets are deliberately short: full memory content is only returned
# by ``get_memory_detail`` so a paginated list cannot leak large payloads.
SNIPPET_CHARS = 240
MAX_LIST_LIMIT = 100
MAX_Q_CHARS = 200
MAX_AUDIT_LIMIT = 200
MAX_SESSION_MESSAGES = 500

# Legacy lowercase status values remain in old databases; filters must match
# them while still exposing canonical statuses to the console.
_LEGACY_STATUS_ALIASES = {
    "ACTIVE": ("active",),
    "HISTORICAL": ("historical", "superseded", "archived"),
    "DELETED": ("deleted",),
}

_MODULE_START_TIME = time.time()


def _process_start_time() -> float:
    """Prefer the daemon process watermark; fall back to this module's import."""
    main_module = sys.modules.get("src.main")
    value = getattr(main_module, "DAEMON_START_TIME", None) if main_module else None
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return float(value)
    return _MODULE_START_TIME


# ---------------------------------------------------------------------------
# small helpers
# ---------------------------------------------------------------------------
def _as_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _file_size(path: Any) -> int:
    try:
        return int(os.path.getsize(str(path)))
    except (OSError, TypeError, ValueError):
        return 0


def _mask_url(value: Any) -> Optional[str]:
    """Strip userinfo and credential-bearing query params before display."""
    if not isinstance(value, str) or not value:
        return value if value is not None else None
    try:
        parts = urlsplit(value)
        host = parts.hostname or ""
        try:
            port = parts.port
        except ValueError:
            port = None
        if ":" in host and not host.startswith("["):
            host = f"[{host}]"
        if port:
            host = f"{host}:{port}"
        sensitive = ("token", "secret", "password", "api_key", "apikey", "credential")
        query_pairs = [
            (key, item)
            for key, item in parse_qsl(parts.query, keep_blank_values=True)
            if not any(part in key.lower() for part in sensitive)
        ]
        return urlunsplit(
            (parts.scheme, host, parts.path, urlencode(query_pairs), "")
        )
    except ValueError:
        return "***"


def _model_state(engine: Any) -> str:
    raw = getattr(engine, "state", None)
    if raw is None:
        return "UNKNOWN"
    value = getattr(raw, "value", None)
    if isinstance(value, str):
        return value
    if isinstance(raw, str):
        return raw
    return "UNKNOWN"


def _model_info(engine: Any, config: Any = None) -> Dict[str, Any]:
    state = _model_state(engine)
    model_cfg = getattr(config, "model", None)
    return {
        "state": state,
        "ok": state not in ("UNKNOWN", "ERROR"),
        "name": getattr(model_cfg, "name_or_path", None),
        "device": getattr(model_cfg, "device", None),
        "error": None,
    }


def _qdrant_info(qdrant: Any, config: Any) -> Dict[str, Any]:
    qdrant_cfg = getattr(config, "qdrant", None)
    info: Dict[str, Any] = {
        "ok": False,
        "url": _mask_url(getattr(qdrant_cfg, "url", None)),
        "error": None,
    }
    try:
        if qdrant is None:
            info["error"] = "Qdrant manager unavailable"
            return info
        healthy = getattr(qdrant, "is_healthy", None)
        if callable(healthy):
            info["ok"] = bool(healthy())
        else:
            client = getattr(qdrant, "client", None)
            if client is None:
                info["error"] = "Qdrant client unavailable"
                return info
            client.get_collections()
            info["ok"] = True
        if not info["ok"]:
            info["error"] = "Qdrant health check returned false"
    except Exception as exc:  # never let a dependency take down the overview
        info["ok"] = False
        info["error"] = str(exc) or exc.__class__.__name__
    return info


def _sqlite_health(store: Any) -> tuple:
    try:
        with store._lock:
            store.get_connection().execute("SELECT 1").fetchone()
        return True, None
    except Exception as exc:
        return False, str(exc) or exc.__class__.__name__


def _escape_like(value: str) -> str:
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _status_variants(normalized: str) -> List[str]:
    variants = {(normalized or "").strip().lower()}
    variants.update(_LEGACY_STATUS_ALIASES.get(normalized, ()))
    return sorted(v for v in variants if v)


def _parse_json_list(value: Any) -> List[Any]:
    try:
        parsed = json.loads(value or "[]")
        return parsed if isinstance(parsed, list) else []
    except (TypeError, ValueError):
        return []


def _parse_detail(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, (dict, list)):
        return value
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            return json.loads(text)
        except (TypeError, ValueError):
            return value
    return value


def _validate_limit(limit: Any, maximum: int = MAX_LIST_LIMIT) -> int:
    if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= maximum:
        raise ValueError(f"limit must be an integer between 1 and {maximum}")
    return limit


def _validate_offset(offset: Any) -> int:
    if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
        raise ValueError("offset must be a non-negative integer")
    return offset


# ---------------------------------------------------------------------------
# audit helpers (memory_audit_log + admin_audit_log)
# ---------------------------------------------------------------------------
_AUDIT_UNION_SQL = """
SELECT 'memory' AS source, id, memory_id, memory_id AS target,
       operator AS actor, action, detail, timestamp AS created_at
FROM memory_audit_log
WHERE (? IS NULL OR memory_id = ?)
UNION ALL
SELECT 'admin' AS source, id, NULL AS memory_id, target,
       actor, action, detail, created_at
FROM admin_audit_log
WHERE (? IS NULL OR target = ?)
ORDER BY created_at DESC, source ASC, id DESC
LIMIT ?
"""


def _merged_audit(cursor: Any, memory_id: Optional[str], limit: int) -> List[Dict[str, Any]]:
    cursor.execute(
        _AUDIT_UNION_SQL,
        (memory_id, memory_id, memory_id, memory_id, limit),
    )
    items: List[Dict[str, Any]] = []
    for row in cursor.fetchall():
        item = dict(row)
        item["detail"] = _parse_detail(item.get("detail"))
        items.append(item)
    return items


def _audit_counts(cursor: Any, memory_id: Optional[str]) -> int:
    cursor.execute(
        "SELECT COUNT(*) FROM memory_audit_log WHERE (? IS NULL OR memory_id = ?);",
        (memory_id, memory_id),
    )
    memory_total = _as_int(cursor.fetchone()[0])
    cursor.execute(
        "SELECT COUNT(*) FROM admin_audit_log WHERE (? IS NULL OR target = ?);",
        (memory_id, memory_id),
    )
    admin_total = _as_int(cursor.fetchone()[0])
    return memory_total + admin_total


# ---------------------------------------------------------------------------
# overview / projects
# ---------------------------------------------------------------------------
def _outbox_counts(cursor: Any, now: int) -> Dict[str, Any]:
    cursor.execute("SELECT COUNT(*) FROM memory_projection_outbox;")
    total = _as_int(cursor.fetchone()[0])
    by_status: Dict[str, int] = {"pending": 0, "done": 0, "dead_letter": 0}
    cursor.execute(
        "SELECT status, COUNT(*) FROM memory_projection_outbox GROUP BY status;"
    )
    for status, count in cursor.fetchall():
        by_status[str(status)] = _as_int(count)
    cursor.execute(
        "SELECT MIN(created_at) FROM memory_projection_outbox WHERE status = 'pending';"
    )
    oldest_pending_at = cursor.fetchone()[0]
    oldest_pending_at = _as_int(oldest_pending_at) if oldest_pending_at is not None else None
    age = max(0, now - oldest_pending_at) if oldest_pending_at is not None else None
    return {
        "total": total,
        "by_status": dict(sorted(by_status.items())),
        "oldest_pending_at": oldest_pending_at,
        "oldest_pending_age_seconds": age,
    }


def _overview_counts(store: Any, now: int) -> Dict[str, Any]:
    with store._lock:
        cursor = store.get_connection().cursor()

        cursor.execute("SELECT COUNT(*) FROM memories;")
        memory_total = _as_int(cursor.fetchone()[0])
        by_status: Dict[str, int] = {}
        cursor.execute("SELECT status, COUNT(*) FROM memories GROUP BY status;")
        for status, count in cursor.fetchall():
            normalized = normalize_status(status)
            by_status[normalized] = by_status.get(normalized, 0) + _as_int(count)
        by_project: Dict[str, int] = {}
        cursor.execute(
            "SELECT COALESCE(NULLIF(TRIM(project_id), ''), 'global') AS project_id, COUNT(*) "
            "FROM memories GROUP BY project_id ORDER BY project_id ASC;"
        )
        for project_id, count in cursor.fetchall():
            by_project[str(project_id)] = _as_int(count)

        cursor.execute(
            "SELECT COUNT(*) FROM curation_candidates "
            "WHERE state = 'PROPOSED' AND matched_rule_id = 'COGNITIVE_DISTILL' "
            "AND operation IN ('EXTRACT', 'UPDATE');"
        )
        candidate_pending = _as_int(cursor.fetchone()[0])

        outbox = _outbox_counts(cursor, now)

        cursor.execute("SELECT COUNT(*) FROM sessions;")
        session_count = _as_int(cursor.fetchone()[0])
        cursor.execute("SELECT COUNT(*) FROM messages;")
        message_count = _as_int(cursor.fetchone()[0])

    return {
        "memory_counts": {
            "total": memory_total,
            "by_status": dict(sorted(by_status.items())),
            "by_project": by_project,
        },
        "candidate_counts": {"pending": candidate_pending},
        "outbox_counts": outbox,
        "session_count": session_count,
        "message_count": message_count,
    }


def overview(store: Any, engine: Any, qdrant: Any, config: Any) -> Dict[str, Any]:
    """Aggregate console overview; dependency failures degrade, never raise."""
    now = int(time.time())
    degraded: List[str] = []

    try:
        model = _model_info(engine, config)
    except Exception as exc:
        model = {
            "state": "UNKNOWN",
            "ok": False,
            "name": getattr(getattr(config, "model", None), "name_or_path", None),
            "device": getattr(getattr(config, "model", None), "device", None),
            "error": str(exc) or exc.__class__.__name__,
        }
        degraded.append("model")
    if model.get("state") in ("UNKNOWN", "ERROR") and "model" not in degraded:
        degraded.append("model")

    qdrant_info = _qdrant_info(qdrant, config)
    if not qdrant_info["ok"]:
        degraded.append("qdrant")

    db_path = getattr(getattr(config, "storage", None), "sqlite_path", None)
    if not db_path:
        db_path = getattr(store, "db_path", "")
    main_size = _file_size(db_path)
    wal_size = _file_size(f"{db_path}-wal")

    sqlite_ok, sqlite_error = _sqlite_health(store)
    if not sqlite_ok:
        degraded.append("sqlite")

    counts: Dict[str, Any] = {
        "memory_counts": {"total": 0, "by_status": {}, "by_project": {}},
        "candidate_counts": {"pending": 0},
        "outbox_counts": {
            "total": 0,
            "by_status": {"dead_letter": 0, "done": 0, "pending": 0},
            "oldest_pending_at": None,
            "oldest_pending_age_seconds": None,
        },
        "session_count": 0,
        "message_count": 0,
    }
    try:
        counts.update(_overview_counts(store, now))
    except Exception as exc:
        sqlite_ok = False
        sqlite_error = str(exc) or exc.__class__.__name__
        if "sqlite" not in degraded:
            degraded.append("sqlite")
        if "sqlite_counts" not in degraded:
            degraded.append("sqlite_counts")

    result: Dict[str, Any] = {
        "version": get_version(),
        "generated_at": now,
        "started_at": int(_process_start_time()),
        "uptime_seconds": max(0, int(now - _process_start_time())),
        "degraded": degraded,
        "model": model,
        "sqlite": {
            "ok": sqlite_ok,
            "path": str(db_path),
            "size_bytes": main_size,
            "error": sqlite_error,
        },
        "qdrant": qdrant_info,
        **counts,
        "db_size_bytes": main_size + wal_size,
    }
    # Convenience aliases for consumers that expect flat health/count fields.
    result["model_state"] = model.get("state")
    result["sqlite_ok"] = sqlite_ok
    result["qdrant_ok"] = qdrant_info.get("ok", False)
    result["memory_total"] = counts["memory_counts"]["total"]
    result["candidate_pending"] = counts["candidate_counts"]["pending"]
    result["candidate_count"] = counts["candidate_counts"]["pending"]
    result["outbox"] = {
        **counts["outbox_counts"]["by_status"],
        **counts["outbox_counts"],
    }
    result["sessions_count"] = counts["session_count"]
    result["messages_count"] = counts["message_count"]
    result["db_path"] = str(db_path)
    result["db_size"] = main_size + wal_size
    return result


def projects(store: Any) -> Dict[str, Any]:
    """Sorted distinct project ids found in memories and sessions."""
    with store._lock:
        cursor = store.get_connection().cursor()
        cursor.execute(
            """
            SELECT project_id FROM memories
            WHERE project_id IS NOT NULL AND TRIM(project_id) <> ''
            UNION
            SELECT project_id FROM sessions
            WHERE project_id IS NOT NULL AND TRIM(project_id) <> ''
            """
        )
        values = {
            str(row[0]).strip()
            for row in cursor.fetchall()
            if row is not None and row[0] is not None and str(row[0]).strip()
        }
    ordered = sorted(values)
    return {"projects": ordered, "total": len(ordered)}


# ---------------------------------------------------------------------------
# memories
# ---------------------------------------------------------------------------
def _memory_filters(
    q: Optional[str],
    project_id: Optional[str],
    memory_type: Optional[str],
    status: Optional[str],
) -> tuple:
    clauses: List[str] = []
    args: List[Any] = []

    if q is not None:
        q = str(q).strip()
        if q:
            if len(q) > MAX_Q_CHARS:
                raise ValueError(f"q must be at most {MAX_Q_CHARS} characters")
            pattern = f"%{_escape_like(q)}%"
            clauses.append(
                "(content LIKE ? ESCAPE '\\' OR memory_id LIKE ? ESCAPE '\\')"
            )
            args.extend([pattern, pattern])

    if project_id is not None:
        project_id = str(project_id).strip()
        if project_id:
            clauses.append("project_id = ?")
            args.append(project_id)

    if memory_type is not None:
        memory_type = str(memory_type).strip()
        if memory_type:
            clauses.append("type = ?")
            args.append(memory_type)

    if status is not None:
        normalized = normalize_status(status)
        if normalized not in CANONICAL_STATUSES:
            raise ValueError(
                f"Invalid memory status: '{status}'. Must be one of {sorted(CANONICAL_STATUSES)}"
            )
        variants = _status_variants(normalized)
        placeholders = ", ".join("?" for _ in variants)
        clauses.append(f"LOWER(TRIM(status)) IN ({placeholders})")
        args.extend(variants)

    where = f" WHERE {' AND '.join(clauses)}" if clauses else ""
    return where, args


def list_memories(
    store: Any,
    q: Optional[str] = None,
    project_id: Optional[str] = None,
    type: Optional[str] = None,
    status: Optional[str] = None,
    limit: int = 20,
    offset: int = 0,
) -> Dict[str, Any]:
    """Paginated memory list with snippet-only content and strict filters."""
    limit = _validate_limit(limit)
    offset = _validate_offset(offset)
    where, args = _memory_filters(q, project_id, type, status)

    with store._lock:
        cursor = store.get_connection().cursor()
        cursor.execute(f"SELECT COUNT(*) FROM memories{where};", tuple(args))
        total = _as_int(cursor.fetchone()[0])
        cursor.execute(
            f"""
            SELECT memory_id, project_id, type, status, version,
                   substr(content, 1, {SNIPPET_CHARS + 1}) AS content_snippet,
                   length(content) AS content_length,
                   source_agent, collection_name, projection_class,
                   projection_revision, created_at, updated_at
            FROM memories
            {where}
            ORDER BY updated_at DESC, memory_id ASC
            LIMIT ? OFFSET ?;
            """,
            tuple(args + [limit, offset]),
        )
        rows = cursor.fetchall()

    items: List[Dict[str, Any]] = []
    for row in rows:
        item = dict(row)
        snippet = item.get("content_snippet") or ""
        if len(snippet) > SNIPPET_CHARS:
            snippet = snippet[:SNIPPET_CHARS]
        content_length = _as_int(item.get("content_length"))
        items.append(
            {
                "memory_id": item.get("memory_id"),
                "project_id": item.get("project_id"),
                "type": item.get("type"),
                "status": normalize_status(item.get("status")),
                "version": _as_int(item.get("version"), 1),
                "content_snippet": snippet,
                "content_length": content_length,
                "content_truncated": content_length > len(snippet),
                "source_agent": item.get("source_agent"),
                "collection_name": item.get("collection_name"),
                "projection_class": item.get("projection_class"),
                "projection_revision": _as_int(item.get("projection_revision")),
                "created_at": item.get("created_at"),
                "updated_at": item.get("updated_at"),
            }
        )
    return {"items": items, "total": total, "limit": limit, "offset": offset}


def get_memory_detail(store: Any, memory_id: str) -> Optional[Dict[str, Any]]:
    """Full memory row plus revisions, evidence and merged audit history."""
    if not isinstance(memory_id, str) or not memory_id.strip():
        raise ValueError("memory_id must be a non-empty string")
    memory_id = memory_id.strip()

    with store._lock:
        cursor = store.get_connection().cursor()
        cursor.execute("SELECT * FROM memories WHERE memory_id = ?;", (memory_id,))
        row = cursor.fetchone()
        if row is None:
            return None

        memory = dict(row)
        memory["source_refs"] = _parse_json_list(memory.get("source_refs"))
        memory["conflicts_with"] = _parse_json_list(memory.get("conflicts_with"))
        memory["status"] = normalize_status(memory.get("status"))

        cursor.execute(
            """
            SELECT id, memory_id, version, content, updated_by_agent,
                   updated_at, change_reason
            FROM memory_revisions
            WHERE memory_id = ?
            ORDER BY version ASC, id ASC;
            """,
            (memory_id,),
        )
        revisions = [dict(r) for r in cursor.fetchall()]

        cursor.execute(
            """
            SELECT e.memory_id, e.message_id, e.session_id, e.evidence_strength,
                   e.linked_at, m.role, m.content, m.sequence, m.source_type,
                   m.created_at
            FROM memory_evidence e
            LEFT JOIN raw_messages m ON m.message_id = e.message_id
            WHERE e.memory_id = ?
            ORDER BY e.linked_at ASC, e.message_id ASC;
            """,
            (memory_id,),
        )
        evidence = [dict(r) for r in cursor.fetchall()]

        audit = _merged_audit(cursor, memory_id, MAX_AUDIT_LIMIT)

    return {
        "memory": memory,
        "revisions": revisions,
        "evidence": evidence,
        "audit": audit,
    }


# ---------------------------------------------------------------------------
# sessions
# ---------------------------------------------------------------------------
def list_sessions(
    store: Any,
    project_id: Optional[str] = None,
    agent: Optional[str] = None,
    limit: int = 20,
    offset: int = 0,
) -> Dict[str, Any]:
    limit = _validate_limit(limit)
    offset = _validate_offset(offset)

    clauses: List[str] = []
    args: List[Any] = []
    if project_id is not None:
        project_id = str(project_id).strip()
        if project_id:
            clauses.append("s.project_id = ?")
            args.append(project_id)
    if agent is not None:
        agent = str(agent).strip()
        if agent:
            clauses.append("s.agent_id = ?")
            args.append(agent)
    where = f" WHERE {' AND '.join(clauses)}" if clauses else ""

    with store._lock:
        cursor = store.get_connection().cursor()
        cursor.execute(f"SELECT COUNT(*) FROM sessions s{where};", tuple(args))
        total = _as_int(cursor.fetchone()[0])
        cursor.execute(
            f"""
            SELECT s.session_id, s.agent_id, s.project_id, s.started_at,
                   s.ended_at, s.status,
                   (SELECT COUNT(*) FROM messages m WHERE m.session_id = s.session_id)
                       AS message_count
            FROM sessions s
            {where}
            ORDER BY s.started_at DESC, s.session_id ASC
            LIMIT ? OFFSET ?;
            """,
            tuple(args + [limit, offset]),
        )
        rows = cursor.fetchall()

    return {
        "items": [dict(r) for r in rows],
        "total": total,
        "limit": limit,
        "offset": offset,
    }


def get_session_detail(store: Any, session_id: str) -> Optional[Dict[str, Any]]:
    if not isinstance(session_id, str) or not session_id.strip():
        raise ValueError("session_id must be a non-empty string")
    session_id = session_id.strip()

    with store._lock:
        cursor = store.get_connection().cursor()
        cursor.execute("SELECT * FROM sessions WHERE session_id = ?;", (session_id,))
        row = cursor.fetchone()
        if row is None:
            return None
        session = dict(row)

        cursor.execute(
            "SELECT COUNT(*) FROM messages WHERE session_id = ?;", (session_id,)
        )
        total_messages = _as_int(cursor.fetchone()[0])

        cursor.execute(
            """
            SELECT message_id, role, content, content_hash, sequence, timestamp
            FROM messages
            WHERE session_id = ?
            ORDER BY sequence ASC, timestamp ASC
            LIMIT ?;
            """,
            (session_id, MAX_SESSION_MESSAGES),
        )
        messages = [dict(r) for r in cursor.fetchall()]

    session["message_count"] = total_messages
    checkpoints = store.get_session_checkpoints(session_id)
    return {
        "session": session,
        "messages": messages,
        "message_count": total_messages,
        "messages_truncated": total_messages > len(messages),
        "checkpoints": checkpoints,
    }


# ---------------------------------------------------------------------------
# audit / outbox / system info
# ---------------------------------------------------------------------------
def list_audit(
    store: Any,
    memory_id: Optional[str] = None,
    limit: int = 50,
) -> Dict[str, Any]:
    limit = _validate_limit(limit, MAX_AUDIT_LIMIT)
    if memory_id is not None:
        memory_id = str(memory_id).strip() or None

    with store._lock:
        cursor = store.get_connection().cursor()
        items = _merged_audit(cursor, memory_id, limit)
        total = _audit_counts(cursor, memory_id)
    return {"items": items, "total": total, "limit": limit}


def outbox_summary(store: Any) -> Dict[str, Any]:
    now = int(time.time())
    with store._lock:
        cursor = store.get_connection().cursor()
        return _outbox_counts(cursor, now)


def _masked_config(config: Any) -> Dict[str, Any]:
    server = getattr(config, "server", None)
    model = getattr(config, "model", None)
    storage = getattr(config, "storage", None)
    qdrant = getattr(config, "qdrant", None)
    search = getattr(config, "search", None)
    distillation = getattr(config, "distillation", None)

    return {
        "server": {
            "business_socket": getattr(server, "business_socket", None),
            "admin_socket": getattr(server, "admin_socket", None),
            "max_request_bytes": getattr(server, "max_request_bytes", None),
            "drain_timeout_seconds": getattr(server, "drain_timeout_seconds", None),
            "allowed_agents": [str(a) for a in (getattr(server, "allowed_agents", None) or [])],
            "denied_agents": [str(a) for a in (getattr(server, "denied_agents", None) or [])],
        },
        "model": {
            "name_or_path": getattr(model, "name_or_path", None),
            "device": getattr(model, "device", None),
            "fp16": getattr(model, "fp16", None),
            "max_batch": getattr(model, "max_batch", None),
            "max_queue_size": getattr(model, "max_queue_size", None),
            "idle_timeout_seconds": getattr(model, "idle_timeout_seconds", None),
            "max_token_length": getattr(model, "max_token_length", None),
            "preload_on_start": getattr(model, "preload_on_start", None),
        },
        "storage": {
            "sqlite_path": getattr(storage, "sqlite_path", None),
            "busy_timeout": getattr(storage, "busy_timeout", None),
            "wal_enabled": getattr(storage, "wal_enabled", None),
            "idempotency_retention_days": getattr(storage, "idempotency_retention_days", None),
        },
        "qdrant": {
            "url": _mask_url(getattr(qdrant, "url", None)),
            "api_key_set": bool(getattr(qdrant, "api_key", None)),
            "timeout": getattr(qdrant, "timeout", None),
            "prefer_grpc": getattr(qdrant, "prefer_grpc", None),
            "collections": [str(c) for c in (getattr(qdrant, "collections", None) or [])],
        },
        "search": {
            "project_fallback_ids": [
                str(p) for p in (getattr(search, "project_fallback_ids", None) or [])
            ],
            "allowed_collections": [
                str(c) for c in (getattr(search, "allowed_collections", None) or [])
            ],
            "default_score_threshold": getattr(search, "default_score_threshold", None),
            "local_timezone": getattr(search, "local_timezone", None),
        },
        "distillation": {
            "enable_external_model": getattr(distillation, "enable_external_model", None),
            "base_url": _mask_url(getattr(distillation, "base_url", None)),
            "model": getattr(distillation, "model", None),
            "timeout": getattr(distillation, "timeout", None),
            "max_retries": getattr(distillation, "max_retries", None),
            "api_key_set": bool(getattr(distillation, "api_key", None)),
        },
    }


def system_info(store: Any, config: Any, engine: Any) -> Dict[str, Any]:
    server = getattr(config, "server", None)
    qdrant = getattr(config, "qdrant", None)
    storage = getattr(config, "storage", None)
    db_path = getattr(storage, "sqlite_path", None) or getattr(store, "db_path", None)
    try:
        model = _model_info(engine, config)
    except Exception as exc:
        model = {
            "state": "UNKNOWN",
            "ok": False,
            "name": getattr(getattr(config, "model", None), "name_or_path", None),
            "device": getattr(getattr(config, "model", None), "device", None),
            "error": str(exc) or exc.__class__.__name__,
        }
    return {
        "version": get_version(),
        "generated_at": int(time.time()),
        "allowed_agents": [str(a) for a in (getattr(server, "allowed_agents", None) or [])],
        "denied_agents": [str(a) for a in (getattr(server, "denied_agents", None) or [])],
        "collections": [str(c) for c in (getattr(qdrant, "collections", None) or [])],
        "db_path": str(db_path) if db_path is not None else None,
        "model": model,
        "config": _masked_config(config),
    }
