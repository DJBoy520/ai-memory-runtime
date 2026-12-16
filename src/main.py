"""
AI Memory Runtime - Main Daemon Entrypoint.
Initializes Core Services (SessionStore, BGEM3Engine, QdrantManager, MemoryService),
hosts the DualUDSServer on dedicated Business UDS and Admin UDS,
and serves Agent RPC calls with full lifecycle and backpressure governance.
"""

import asyncio
import logging
import os
import re
import signal
import sys
import time
from pathlib import Path
from typing import Any, Dict

# Ensure project root is in sys.path before importing config
_PROJECT_ROOT = str(Path(__file__).resolve().parent.parent)
if _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)

from src.admin import read_api
from src.config_runtime import (
    apply_runtime_updates,
    config_view,
    load_config_with_overrides,
    save_overrides,
    set_config_value,
    validate_updates,
)
from config.settings import check_and_fix_file_permissions, load_config
from src.core.engine import BGEM3Engine
from src.core.qdrant import QdrantManager
from src.core.request_context import (
    get_client_ref,
    get_request_id,
    new_request_id,
    reset_client_ref,
    reset_request_id,
    set_client_ref,
    set_request_id,
)
from src.core.session_store import SessionStore
from src.interfaces.ipc.auth import authorize_agent
from src.interfaces.ipc.errors import RpcInvalidArgument, RpcMethodNotFound, RpcNotFound
from src.interfaces.ipc.server import DualUDSServer
from src.service.memory_service import MemoryService
from src.service.memory_status import CANONICAL_STATUSES, normalize_status
from src.service.candidate_review import approve_candidate, list_candidates, reject_candidate
from src.service.metrics import METRICS
from src.service.outbox_worker import OutboxWorker

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [%(name)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stderr)]
)
logger = logging.getLogger("AMR-Daemon")

# Process start watermark for the admin overview uptime card.
DAEMON_START_TIME = time.time()


_ADMIN_MAX_LIMIT = 100
_ADMIN_ACTOR_MAX = 128
_ADMIN_Q_MAX = 200
_ADMIN_TEXT_MAX = 200
_ADMIN_REASON_MAX = 2000
_ADMIN_REJECT_REASON_MAX = 1000
_EVIDENCE_DIGEST_RE = re.compile(r"[0-9a-f]{64}")


def _admin_required_text(params: Dict[str, Any], key: str, max_length: int = _ADMIN_TEXT_MAX) -> str:
    value = params.get(key)
    if not isinstance(value, str) or not value.strip():
        raise RpcInvalidArgument(f"Parameter '{key}' is required and must be a non-empty string.")
    value = value.strip()
    if len(value) > max_length:
        raise RpcInvalidArgument(f"Parameter '{key}' must be at most {max_length} characters.")
    return value


def _admin_optional_text(params: Dict[str, Any], key: str, max_length: int = _ADMIN_TEXT_MAX):
    value = params.get(key)
    if value is None:
        return None
    if not isinstance(value, str):
        raise RpcInvalidArgument(f"Parameter '{key}' must be a string.")
    value = value.strip()
    if not value:
        return None
    if len(value) > max_length:
        raise RpcInvalidArgument(f"Parameter '{key}' must be at most {max_length} characters.")
    return value


def _admin_required_int(params: Dict[str, Any], key: str, minimum: int = 1) -> int:
    value = params.get(key)
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise RpcInvalidArgument(f"Parameter '{key}' is required and must be an integer >= {minimum}.")
    return value


def _admin_optional_int(params: Dict[str, Any], key: str, minimum: int = 1):
    value = params.get(key)
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise RpcInvalidArgument(f"Parameter '{key}' must be an integer >= {minimum}.")
    return value


def _admin_actor(params: Dict[str, Any]) -> str:
    raw = params.get("actor")
    if raw is None:
        return "admin"
    if not isinstance(raw, str):
        raise RpcInvalidArgument("Parameter 'actor' must be a non-empty string.")
    raw = raw.strip()
    if not raw:
        # Mirrors `params.get("actor") or "admin"` for clients that send "".
        return "admin"
    if len(raw) > _ADMIN_ACTOR_MAX:
        raise RpcInvalidArgument(f"Parameter 'actor' must be at most {_ADMIN_ACTOR_MAX} characters.")
    return raw


def _admin_pagination(params: Dict[str, Any], default_limit: int = 20):
    limit = params.get("limit", default_limit)
    if limit is None:
        limit = default_limit
    if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= _ADMIN_MAX_LIMIT:
        raise RpcInvalidArgument(
            f"Parameter 'limit' must be an integer between 1 and {_ADMIN_MAX_LIMIT}."
        )
    offset = params.get("offset", 0)
    if offset is None:
        offset = 0
    if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
        raise RpcInvalidArgument("Parameter 'offset' must be a non-negative integer.")
    return limit, offset


def _admin_status(params: Dict[str, Any], required: bool = True):
    raw = params.get("status")
    if raw is None:
        if required:
            raise RpcInvalidArgument("Parameter 'status' is required.")
        return None
    if not isinstance(raw, str) or not raw.strip():
        raise RpcInvalidArgument("Parameter 'status' must be a non-empty string.")
    normalized = normalize_status(raw)
    if normalized not in CANONICAL_STATUSES:
        raise RpcInvalidArgument(
            f"Invalid status '{raw}', must be one of {sorted(CANONICAL_STATUSES)}."
        )
    return normalized


def _admin_evidence_digest(params: Dict[str, Any]) -> str:
    digest = params.get("evidence_digest")
    if digest is None:
        digest = params.get("expected_evidence_digest")
    if not isinstance(digest, str) or not _EVIDENCE_DIGEST_RE.fullmatch(digest):
        raise RpcInvalidArgument(
            "Parameter 'evidence_digest' is required and must be 64 lowercase hex characters."
        )
    return digest


async def _record_admin_audit(
    store: Any,
    actor: str,
    action: str,
    target: str,
    detail: Any,
) -> None:
    """Best-effort admin audit; never turns a committed write into an RPC error."""
    try:
        await asyncio.to_thread(store.record_admin_audit, actor, action, target, detail)
    except Exception:
        logger.warning(
            "Failed to record admin audit (action=%s, target=%s)",
            action,
            target,
            exc_info=True,
        )


class RequestContextFilter(logging.Filter):
    """把 request_id 和 client_ref 注入 LogRecord（未设置时默认 '-'）。"""

    def filter(self, record: logging.LogRecord) -> bool:
        record.request_id = get_request_id()
        record.client_ref = get_client_ref()
        return True


class AMRApplication:
    def __init__(
        self,
        config_path: str = None,
        *,
        engine=None,
        qdrant_manager=None,
        session_store=None,
    ):
        if config_path:
            cfg_file = Path(config_path)
        elif os.environ.get("AMR_CONFIG_PATH"):
            cfg_file = Path(os.environ["AMR_CONFIG_PATH"])
        else:
            cfg_file = Path(__file__).resolve().parent.parent / "config" / "config.yaml"

        check_and_fix_file_permissions(cfg_file)
        self.config_overrides_path = os.environ.get("AMR_CONFIG_OVERRIDES_FILE") or "config/runtime/overrides.json"
        self.config = load_config_with_overrides(cfg_file, self.config_overrides_path)

        logger.info("Initializing Storage (SQLite WAL)...")
        self.session_store = session_store if session_store is not None else SessionStore(config=self.config)

        logger.info("Initializing BGE-M3 Engine (configured device: %s)...", self.config.model.device)
        self.engine = engine if engine is not None else BGEM3Engine(config=self.config.model)

        logger.info("Initializing Qdrant Manager...")
        if qdrant_manager is not None:
            self.qdrant_manager = qdrant_manager
        else:
            self.qdrant_manager = QdrantManager(config=self.config.qdrant)
            self.qdrant_manager.ensure_standard_collections()

        logger.info("Initializing Semantic Memory Service...")
        self.memory_service = MemoryService(
            engine=self.engine,
            qdrant_manager=self.qdrant_manager,
            session_store=self.session_store,
            config=self.config
        )

        # Dual UDS Server: Business vs Admin
        self.server = DualUDSServer(
            config=self.config,
            business_handler=self.dispatch_business_rpc,
            admin_handler=self.dispatch_admin_rpc,
        )

        logger.info("Initializing Outbox Worker...")
        self.outbox_worker = OutboxWorker(
            config=self.config,
            session_store=self.session_store,
            engine=self.engine,
            qdrant_manager=self.qdrant_manager,
        )

    async def dispatch_business_rpc(self, method: str, params: Dict[str, Any]) -> Any:
        """Route business RPC calls strictly from business UDS."""
        if params is None:
            params = {}
        if not isinstance(params, dict):
            raise RpcInvalidArgument(
                f"Parameter 'params' must be a dictionary, got {type(params).__name__}"
            )
        srv_req_id = new_request_id()
        c_ref = params.get("request_id") or params.get("instance_id") or params.get("client_ref") or "-"
        token_rid = set_request_id(srv_req_id)
        token_ref = set_client_ref(str(c_ref))
        try:
            agent_id, instance_id = authorize_agent(self.config, params)

            if method in ("memory.search", "memory_search"):
                raw_status = params.get("status")
                if raw_status:
                    norm_status = [normalize_status(s) for s in raw_status] if isinstance(raw_status, list) else normalize_status(raw_status)
                else:
                    norm_status = None
                raw_inc_hist = params.get("include_history", False)
                if isinstance(raw_inc_hist, str):
                    inc_hist = raw_inc_hist.strip().lower() in ("true", "1", "yes")
                else:
                    inc_hist = bool(raw_inc_hist)
                return await self.memory_service.memory_search(
                    query=params.get("query"),
                    collections=params.get("collections"),
                    project_id=params.get("project_id"),
                    memory_type=params.get("memory_type"),
                    type=params.get("type"),
                    scope=params.get("scope"),
                    limit=params.get("limit", 5),
                    score_threshold=params.get("score_threshold"),
                    include_history=inc_hist,
                    status=norm_status,
                    collection_name=params.get("collection_name"),
                    time_from=params.get("time_from"),
                    time_to=params.get("time_to"),
                    sort_by=params.get("sort_by") or "relevance",
                    include_obsolete=bool(params.get("include_obsolete", False)),
                )
            elif method in ("memory.create", "memory_create"):
                # 写侧集合选择显式拒绝（多模型共识终审 DeepSeek 修正 #5）：
                # "不暴露 schema"不等于"参数被拒"——daemon 入口必须硬拒，防止越权写
                # crypto_standards/project_docs。知识入库走专用摄取管道，不走本入口。
                _create_col = params.get("collection_name")
                _create_allow = list(getattr(self.config.server, "create_collection_allowlist", None) or ["system"])
                if _create_col and _create_col != "ai_memory" and agent_id not in _create_allow:
                    raise RpcInvalidArgument(
                        "collection_name is not accepted on memory.create; "
                        "knowledge ingestion must use the ingestion pipeline"
                    )
                # 幂等仲裁在 SessionStore.execute_idempotent 内与业务写入同事务完成；
                # main 只透传 key 与服务端 request_id，不再做第二套包装。
                return await self.memory_service.memory_create(
                    content=params.get("content"),
                    project_id=params.get("project_id", "global"),
                    type=params.get("type") or params.get("memory_type", "general"),
                    status=params.get("status", "ACTIVE"),
                    agent_id=agent_id,
                    source_refs=params.get("source_refs"),
                    conflicts_with=params.get("conflicts_with"),
                    collection_name=_create_col,
                    idempotency_key=params.get("idempotency_key"),
                    request_id=get_request_id(),
                )
            elif method in ("memory.update", "memory_update"):
                return await self.memory_service.memory_update(
                    memory_id=params.get("memory_id"),
                    content=params.get("content"),
                    type=params.get("type"),
                    status=params.get("status"),
                    expected_version=params.get("expected_version"),
                    change_reason=params.get("change_reason"),
                    agent_id=agent_id,
                    conflicts_with=params.get("conflicts_with"),
                    collection_name=params.get("collection_name"),
                    idempotency_key=params.get("idempotency_key"),
                    request_id=get_request_id(),
                )
            elif method in ("memory.history", "memory_history"):
                return await self.memory_service.memory_history(memory_id=params.get("memory_id"))
            elif method in ("memory.delete", "memory_delete"):
                return await self.memory_service.memory_delete(
                    memory_id=params.get("memory_id"),
                    agent_id=agent_id,
                    reason=params.get("reason"),
                    idempotency_key=params.get("idempotency_key"),
                )
            elif method == "memory.record":
                # 兼容老版接口
                return await self.memory_service.memory_record(
                    content=params.get("content"),
                    memory_type=params.get("memory_type", "fact"),
                    scope=params.get("scope", "global"),
                    project_id=params.get("project_id"),
                    source_agent=agent_id,
                    session_id=params.get("session_id"),
                    source_message_ids=params.get("source_message_ids"),
                    tags=params.get("tags"),
                    collection_name=params.get("collection_name"),
                )
            elif method == "embedding.generate":
                texts = params.get("texts", [])
                return await self.engine.embed(texts)
            elif method in ("memory.get", "memory_get"):
                return await self.memory_service.memory_get(memory_id=params.get("memory_id"))
            elif method in ("memory.update_status", "memory_update_status"):
                return await self.memory_service.memory_update_status(
                    memory_id=params.get("memory_id"),
                    new_status=params.get("new_status"),
                    superseded_by=params.get("superseded_by"),
                )
            elif method in ("session.ingest", "session_ingest"):
                return await self.memory_service.memory_ingest_session(
                    session_id=params.get("session_id"),
                    agent_id=agent_id,
                    project_id=params.get("project_id"),
                    messages=params.get("messages", []),
                    checkpoint=params.get("checkpoint"),
                    idempotency_key=params.get("idempotency_key"),
                )
            elif method in ("session.checkpoint", "session_checkpoint", "memory.session_checkpoint"):
                session_id = params.get("session_id")
                if not session_id or not isinstance(session_id, str) or not session_id.strip():
                    raise RpcInvalidArgument("Parameter 'session_id' is required and must be a non-empty string.")
                project_id = params.get("project_id")
                if not project_id or not isinstance(project_id, str) or not project_id.strip():
                    raise RpcInvalidArgument("Parameter 'project_id' is required and must be a non-empty string.")
                return await self.memory_service.session_checkpoint(
                    session_id=session_id.strip(),
                    agent_id=agent_id,
                    project_id=project_id.strip(),
                    completed=params.get("completed", []),
                    in_progress=params.get("in_progress", []),
                    next_steps=params.get("next_steps", []),
                    context=params.get("context"),
                    checkpoint_id=params.get("checkpoint_id"),
                    idempotency_key=params.get("idempotency_key"),
                    messages=params.get("messages"),
                )
            elif method in ("session.get_handoff", "session_get_handoff", "session.handoff", "memory.get_handoff"):
                project_id = params.get("project_id")
                if not project_id or not isinstance(project_id, str) or not project_id.strip():
                    raise RpcInvalidArgument("Parameter 'project_id' is required and must be a non-empty string.")
                return await self.memory_service.session_get_handoff(
                    project_id=project_id.strip(),
                    session_id=params.get("session_id"),
                    limit=params.get("limit", 1),
                )
            elif method == "memory.candidates":
                return await asyncio.to_thread(list_candidates, self.session_store, params.get("project_id"), params.get("limit", 20))
            elif method == "memory.approve_candidate":
                return await asyncio.to_thread(approve_candidate, self.session_store, params.get("candidate_id"), params.get("project_id"), agent_id, params.get("expected_version"), params.get("change_reason"), params.get("expected_evidence_digest"))
            elif method in ("system.health", "system_health", "system.ping", "ping"):
                def sqlite_readable():
                    try:
                        with self.session_store._lock:
                            self.session_store.get_connection().execute('SELECT name FROM sqlite_master LIMIT 1').fetchone()
                        return True
                    except Exception:
                        return False

                return {
                    "status": "healthy",
                    "service": "ai-memory-runtime",
                    "model_state": self.engine.state.value if hasattr(self.engine, "state") else "ready",
                    "qdrant_ok": self.qdrant_manager.is_healthy() if hasattr(self.qdrant_manager, "is_healthy") else True,
                    "sqlite_ok": await asyncio.to_thread(sqlite_readable),
                }
            elif method in ("system.status", "system_status"):
                return {
                    "status": "running",
                    "allowed_agents": list(self.config.server.allowed_agents),
                    "engine": await self.engine.get_model_status(),
                }
            else:
                raise RpcMethodNotFound(f"Unknown business method: {method}")
        finally:
            reset_client_ref(token_ref)
            reset_request_id(token_rid)

    async def dispatch_admin_rpc(self, method: str, params: Dict[str, Any]) -> Any:
        """Route administration RPC calls strictly from admin UDS."""
        if params is None:
            params = {}
        if not isinstance(params, dict):
            raise RpcInvalidArgument(
                f"Parameter 'params' must be a dictionary, got {type(params).__name__}"
            )
        srv_req_id = new_request_id()
        c_ref = params.get("request_id") or params.get("instance_id") or params.get("client_ref") or "-"
        token_rid = set_request_id(srv_req_id)
        token_ref = set_client_ref(str(c_ref))
        try:
            if method in ("admin.status", "admin_status"):
                status = await self.engine.get_model_status()
                colls = [c.name for c in self.qdrant_manager.client.get_collections().collections]
                return {
                    "engine": status,
                    "collections": colls,
                    "sqlite_path": self.config.storage.sqlite_path,
                    "status": "healthy"
                }
            elif method in ("admin.load", "admin_load"):
                await self.engine.load_model()
                return {"status": "loaded", "state": self.engine.state.value}
            elif method in ("admin.unload", "admin_unload"):
                await self.engine.unload_model()
                return {"status": "unloaded", "state": self.engine.state.value}
            elif method in ("admin.collections", "admin_collections"):
                colls = self.qdrant_manager.client.get_collections().collections
                info = {}
                for c in colls:
                    cnt = self.qdrant_manager.client.count(c.name).count
                    info[c.name] = {"points_count": cnt}
                return info
            elif method in ("admin.snapshot", "admin_snapshot"):
                col = params.get("collection") or (self.config.qdrant.collections[0] if self.config.qdrant.collections else "ai_memory")
                snap = self.qdrant_manager.client.create_snapshot(col)
                return {"collection": col, "snapshot_name": snap.name if hasattr(snap, "name") else str(snap)}
            elif method == "admin.overview":
                return await asyncio.to_thread(
                    read_api.overview,
                    self.session_store,
                    getattr(self, "engine", None),
                    getattr(self, "qdrant_manager", None),
                    getattr(self, "config", None),
                )
            elif method == "admin.projects":
                return await asyncio.to_thread(read_api.projects, self.session_store)
            elif method == "admin.memories.list":
                q = _admin_optional_text(params, "q", _ADMIN_Q_MAX)
                project_id = _admin_optional_text(params, "project_id")
                memory_type = _admin_optional_text(params, "type")
                status = _admin_status(params, required=False)
                limit, offset = _admin_pagination(params, default_limit=20)
                return await asyncio.to_thread(
                    read_api.list_memories,
                    self.session_store,
                    q,
                    project_id,
                    memory_type,
                    status,
                    limit,
                    offset,
                )
            elif method == "admin.memories.get":
                memory_id = _admin_required_text(params, "memory_id")
                detail = await asyncio.to_thread(
                    read_api.get_memory_detail, self.session_store, memory_id
                )
                if detail is None:
                    raise RpcNotFound(
                        f"Memory '{memory_id}' not found",
                        data={"memory_id": memory_id},
                    )
                return detail
            elif method == "admin.memories.update":
                memory_id = _admin_required_text(params, "memory_id")
                content = params.get("content")
                if not isinstance(content, str) or not content.strip():
                    raise RpcInvalidArgument(
                        "Parameter 'content' is required and must be a non-empty string."
                    )
                if len(content) > 16000:
                    raise RpcInvalidArgument("Parameter 'content' must be at most 16000 characters.")
                if len(content.strip()) < 5:
                    raise RpcInvalidArgument("Parameter 'content' must be at least 5 characters.")
                expected_version = _admin_required_int(params, "expected_version")
                change_reason = _admin_required_text(
                    params, "change_reason", _ADMIN_REASON_MAX
                )
                actor = _admin_actor(params)
                result = await self.memory_service.memory_update(
                    memory_id=memory_id,
                    content=content,
                    expected_version=expected_version,
                    change_reason=change_reason,
                    agent_id=actor,
                )
                await _record_admin_audit(
                    self.session_store,
                    actor,
                    "admin.memory.update",
                    memory_id,
                    {
                        "version": result.get("version"),
                        "projection_status": result.get("projection_status"),
                        "projection_revision": result.get("projection_revision"),
                    },
                )
                return result
            elif method == "admin.memories.status":
                memory_id = _admin_required_text(params, "memory_id")
                status = _admin_status(params, required=True)
                superseded_by = _admin_optional_text(params, "superseded_by")
                raw_status = str(params.get("status", "")).strip().lower()
                # `archived` is the legacy alias for HISTORICAL and does not
                # require a superseding target (mirrors MemoryService).
                if status == "HISTORICAL" and raw_status != "archived" and not superseded_by:
                    raise RpcInvalidArgument(
                        "Parameter 'superseded_by' is required when status is 'HISTORICAL'."
                    )
                actor = _admin_actor(params)
                # `archived` is accepted as a legacy alias but still returns a
                # canonical HISTORICAL status to the console.
                service_status = "archived" if raw_status == "archived" else status
                result = await self.memory_service.memory_update_status(
                    memory_id=memory_id,
                    new_status=service_status,
                    superseded_by=superseded_by,
                    agent_id=actor,
                )
                if result.get("previous_status") is not None:
                    result["previous_status"] = normalize_status(result["previous_status"])
                if result.get("current_status") is not None:
                    result["current_status"] = normalize_status(result["current_status"])
                await _record_admin_audit(
                    self.session_store,
                    actor,
                    "admin.memory.status",
                    memory_id,
                    {
                        "status": status,
                        "superseded_by": superseded_by,
                        "previous_status": result.get("previous_status"),
                        "current_status": result.get("current_status"),
                    },
                )
                return result
            elif method == "admin.memories.delete":
                memory_id = _admin_required_text(params, "memory_id")
                reason = _admin_required_text(params, "reason", _ADMIN_REASON_MAX)
                actor = _admin_actor(params)
                result = await self.memory_service.memory_delete(
                    memory_id=memory_id,
                    agent_id=actor,
                    reason=reason,
                )
                await _record_admin_audit(
                    self.session_store,
                    actor,
                    "admin.memory.delete",
                    memory_id,
                    {
                        "reason": reason,
                        "status": result.get("current_status", "DELETED"),
                    },
                )
                return result
            elif method == "admin.candidates.list":
                project_id = _admin_required_text(params, "project_id")
                limit, _ = _admin_pagination(params, default_limit=20)
                return await asyncio.to_thread(
                    list_candidates, self.session_store, project_id, limit
                )
            elif method == "admin.candidates.approve":
                candidate_id = _admin_required_text(params, "candidate_id")
                project_id = _admin_required_text(params, "project_id")
                evidence_digest = _admin_evidence_digest(params)
                expected_version = _admin_optional_int(params, "expected_version")
                change_reason = _admin_optional_text(
                    params, "change_reason", _ADMIN_REASON_MAX
                )
                actor = _admin_actor(params)
                result = await asyncio.to_thread(
                    approve_candidate,
                    self.session_store,
                    candidate_id,
                    project_id,
                    actor,
                    expected_version,
                    change_reason,
                    evidence_digest,
                )
                if not result.get("idempotent_replay"):
                    await _record_admin_audit(
                        self.session_store,
                        actor,
                        "admin.candidate.approve",
                        candidate_id,
                        {
                            "candidate_id": candidate_id,
                            "project_id": project_id,
                            "memory_id": result.get("memory_id"),
                            "status": result.get("status"),
                        },
                    )
                return result
            elif method == "admin.candidates.reject":
                candidate_id = _admin_required_text(params, "candidate_id")
                project_id = _admin_required_text(params, "project_id")
                reason = _admin_required_text(
                    params, "reason", _ADMIN_REJECT_REASON_MAX
                )
                actor = _admin_actor(params)
                result = await asyncio.to_thread(
                    reject_candidate,
                    self.session_store,
                    candidate_id,
                    project_id,
                    reason,
                    actor,
                )
                if not result.get("idempotent_replay"):
                    await _record_admin_audit(
                        self.session_store,
                        actor,
                        "admin.candidate.reject",
                        candidate_id,
                        {
                            "candidate_id": candidate_id,
                            "project_id": project_id,
                            "status": result.get("status"),
                            "reason": reason,
                        },
                    )
                return result
            elif method == "admin.outbox.summary":
                return await asyncio.to_thread(
                    read_api.outbox_summary, self.session_store
                )
            elif method == "admin.sessions.list":
                project_id = _admin_optional_text(params, "project_id")
                agent = _admin_optional_text(params, "agent")
                limit, offset = _admin_pagination(params, default_limit=20)
                return await asyncio.to_thread(
                    read_api.list_sessions,
                    self.session_store,
                    project_id,
                    agent,
                    limit,
                    offset,
                )
            elif method == "admin.sessions.get":
                session_id = _admin_required_text(params, "session_id")
                detail = await asyncio.to_thread(
                    read_api.get_session_detail, self.session_store, session_id
                )
                if detail is None:
                    raise RpcNotFound(
                        f"Session '{session_id}' not found",
                        data={"session_id": session_id},
                    )
                return detail
            elif method == "admin.audit.list":
                memory_id = _admin_optional_text(params, "memory_id")
                limit, _ = _admin_pagination(params, default_limit=50)
                return await asyncio.to_thread(
                    read_api.list_audit, self.session_store, memory_id, limit
                )
            elif method == "admin.system.info":
                return await asyncio.to_thread(
                    read_api.system_info,
                    self.session_store,
                    getattr(self, "config", None),
                    getattr(self, "engine", None),
                )
            elif method == "admin.config.get":
                return await asyncio.to_thread(
                    config_view, self.config, self.config_overrides_path
                )
            elif method == "admin.config.update":
                updates = params.get("updates")
                if not isinstance(updates, dict) or not updates:
                    raise RpcInvalidArgument("Parameter 'updates' must be a non-empty object.")
                actor = _admin_actor(params)
                try:
                    normalized, restart_keys = await asyncio.to_thread(
                        validate_updates, updates, self.config
                    )
                except ValueError as exc:
                    raise RpcInvalidArgument(str(exc)) from None
                try:
                    await asyncio.to_thread(
                        save_overrides, normalized, self.config_overrides_path
                    )
                except OSError as exc:
                    raise RpcInvalidArgument("config overrides could not be saved") from exc
                # Keep the live config model in sync so the UI shows saved
                # values even when a restart is still required.
                for key, value in normalized.items():
                    set_config_value(self.config, key, value)
                restart = await asyncio.to_thread(
                    apply_runtime_updates, self, normalized
                )
                restart = sorted(set(restart) | set(restart_keys))
                await _record_admin_audit(
                    self.session_store,
                    actor,
                    "admin.config.update",
                    "config",
                    {"keys": sorted(normalized), "restart_required": restart},
                )
                return {
                    "updated": sorted(normalized),
                    "restart_required": restart,
                    "config": await asyncio.to_thread(
                        config_view, self.config, self.config_overrides_path
                    ),
                }
            elif method == "admin.audit.record":
                actor = _admin_actor(params)
                action = _admin_required_text(params, "action", _ADMIN_TEXT_MAX)
                target = _admin_optional_text(params, "target", _ADMIN_TEXT_MAX) or "-"
                detail = params.get("detail")
                if detail is not None and not isinstance(detail, dict):
                    raise RpcInvalidArgument("Parameter 'detail' must be an object.")
                await _record_admin_audit(
                    self.session_store, actor, action, target, detail or {}
                )
                return {"status": "ok"}
            elif method in ("status.metrics", "status_metrics", "admin.metrics"):
                return METRICS.snapshot()
            elif method in (
                "outbox.list_dead_letters",
                "outbox_list_dead_letters",
                "admin.outbox.dead_letters",
            ):
                limit = params.get("limit", 50)
                if not isinstance(limit, int) or isinstance(limit, bool) or limit <= 0:
                    raise RpcInvalidArgument(f"Parameter 'limit' must be a positive integer, got {limit}")

                with self.session_store.locked_write_transaction() as conn:
                    cur = conn.cursor()
                    cur.execute(
                        """
                        SELECT id, target_collection, memory_id, projection_revision,
                               retry_count, last_error, dead_letter_at
                        FROM memory_projection_outbox
                        WHERE status = 'dead_letter'
                        ORDER BY dead_letter_at DESC, id DESC
                        LIMIT ?;
                        """,
                        (limit,),
                    )
                    rows = cur.fetchall()
                    dead_letters = [
                        {
                            "id": r["id"],
                            "collections": r["target_collection"],
                            "target_collection": r["target_collection"],
                            "memory_id": r["memory_id"],
                            "revision": r["projection_revision"],
                            "projection_revision": r["projection_revision"],
                            "retry_count": r["retry_count"],
                            "last_error": r["last_error"],
                            "dead_letter_at": r["dead_letter_at"],
                        }
                        for r in rows
                    ]
                    return {"dead_letters": dead_letters, "total": len(dead_letters)}
            elif method in ("outbox.replay", "outbox_replay", "admin.outbox.replay"):
                raw_task_ids = params.get("task_ids")
                if raw_task_ids is None and "task_id" in params:
                    raw_task_ids = [params["task_id"]]

                if raw_task_ids is not None:
                    if isinstance(raw_task_ids, int) and not isinstance(raw_task_ids, bool):
                        task_ids_filter = [raw_task_ids]
                    elif isinstance(raw_task_ids, (list, tuple)):
                        for t in raw_task_ids:
                            if not isinstance(t, int) or isinstance(t, bool):
                                raise RpcInvalidArgument(f"Invalid task_id '{t}', must be integer")
                        task_ids_filter = list(raw_task_ids)
                    else:
                        raise RpcInvalidArgument("task_ids must be a list of integers or integer")
                else:
                    task_ids_filter = None

                with self.session_store.locked_write_transaction() as conn:
                    cur = conn.cursor()
                    if task_ids_filter is not None:
                        if not task_ids_filter:
                            return {"status": "ok", "replayed_count": 0, "task_ids": []}
                        placeholders = ",".join("?" for _ in task_ids_filter)
                        cur.execute(
                            f"SELECT * FROM memory_projection_outbox WHERE id IN ({placeholders});",
                            task_ids_filter,
                        )
                        found_rows = {r["id"]: r for r in cur.fetchall()}
                        for tid in task_ids_filter:
                            if tid not in found_rows:
                                raise RpcNotFound(f"Task #{tid} not found in outbox")
                            if found_rows[tid]["status"] != "dead_letter":
                                raise RpcInvalidArgument(
                                    f"Task #{tid} is not in dead_letter status (status='{found_rows[tid]['status']}')"
                                )
                        target_tasks = [found_rows[tid] for tid in task_ids_filter]
                    else:
                        cur.execute(
                            "SELECT * FROM memory_projection_outbox WHERE status = 'dead_letter' ORDER BY id ASC;"
                        )
                        target_tasks = cur.fetchall()

                    replayed_ids = []
                    now_ts = int(time.time())
                    for task in target_tasks:
                        mid = task["memory_id"]
                        cur.execute(
                            "SELECT projection_revision, collection_name, projection_class FROM memories WHERE memory_id = ?;",
                            (mid,),
                        )
                        mem_row = cur.fetchone()
                        if mem_row is None:
                            # 记忆行已不存在：标 done
                            cur.execute(
                                "UPDATE memory_projection_outbox SET status = 'done', last_error = 'memory row missing; skip', updated_at = ? WHERE id = ?;",
                                (now_ts, task["id"]),
                            )
                            replayed_ids.append(task["id"])
                            continue

                        curr_rev = mem_row["projection_revision"]
                        col = mem_row["collection_name"] or task["target_collection"] or (self.config.qdrant.collections[0] if self.config.qdrant.collections else "ai_memory")

                        # 调用统一入队 helper（以 memories 当前 projection_revision 重新入队，合并 pending）
                        new_pending_id = self.session_store.enqueue_projection_task(
                            cur,
                            memory_id=mid,
                            projection_revision=curr_rev,
                            target_collection=col,
                        )

                        # 原 dead_letter 行标 status='done', last_error='absorbed by pending#<id>'
                        cur.execute(
                            "UPDATE memory_projection_outbox SET status = 'done', last_error = ?, updated_at = ? WHERE id = ?;",
                            (f"absorbed by pending#{new_pending_id}", now_ts, task["id"]),
                        )
                        replayed_ids.append(task["id"])

                    return {"status": "ok", "replayed_count": len(replayed_ids), "task_ids": replayed_ids}
            else:
                raise RpcMethodNotFound(f"Unknown admin method: {method}")
        finally:
            reset_client_ref(token_ref)
            reset_request_id(token_rid)

    async def start(self):
        logger.info("Starting Outbox Worker...")
        self.outbox_worker.start()
        if getattr(getattr(self.config, "model", None), "preload_on_start", False) and hasattr(self.engine, "preload"):
            logger.info("Preloading model in background as preload_on_start=True...")
            asyncio.create_task(self.engine.preload())
        logger.info("Starting AMR Dual UDS Server...")
        await self.server.start()
        logger.info(f"AMR Daemon running on:\n  - Business UDS: {self.config.server.business_socket}\n  - Admin UDS:    {self.config.server.admin_socket}")

    async def stop(self):
        logger.info("Stopping Outbox Worker...")
        await asyncio.to_thread(self.outbox_worker.stop)
        logger.info("Stopping AMR Dual UDS Server...")
        await self.server.stop()
        if hasattr(self, "memory_service") and self.memory_service is not None:
            if hasattr(self.memory_service, "aclose"):
                await self.memory_service.aclose()
            elif hasattr(self.memory_service, "close"):
                await asyncio.to_thread(self.memory_service.close)
        if hasattr(self.engine, "aclose"):
            await self.engine.aclose()
        else:
            self.engine.close()
        self.session_store.close()
        self.qdrant_manager.close()
        logger.info("AMR Daemon stopped cleanly.")


async def main():
    logging.getLogger().addFilter(RequestContextFilter())
    app = AMRApplication()
    await app.start()

    loop = asyncio.get_running_loop()
    stop_event = asyncio.Event()

    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)

    await stop_event.wait()
    await app.stop()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
