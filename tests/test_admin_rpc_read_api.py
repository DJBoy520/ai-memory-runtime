"""Admin read API / read-only RPC tests (overview, lists, details, audit, system)."""
import json
import time
from types import SimpleNamespace

import pytest

from config.settings import AppConfig
from src.core.session_store import SessionStore
from src.interfaces.ipc.errors import RpcInvalidArgument, RpcNotFound
from src.main import AMRApplication
from src.service.memory_service import MemoryService
from src.version import get_version


def _fake_engine(state="READY"):
    return SimpleNamespace(state=SimpleNamespace(value=state))


class _ExplodingEngine:
    @property
    def state(self):
        raise RuntimeError("engine state unavailable")


def _fake_qdrant(healthy=True):
    q = SimpleNamespace(is_healthy=lambda: healthy)
    q.client = SimpleNamespace(get_collections=lambda: SimpleNamespace(collections=[]))
    return q


def _make_app(tmp_path, engine=None, qdrant=None):
    cfg = AppConfig()
    cfg.storage.sqlite_path = str(tmp_path / "admin-read.db")
    cfg.server.allowed_agents = ["dsh", "system"]
    cfg.server.denied_agents = ["blocked"]
    cfg.qdrant.api_key = "qdrant-super-secret"
    store = SessionStore(cfg)
    engine = engine or _fake_engine()
    qdrant = qdrant or _fake_qdrant()
    service = MemoryService(
        engine=engine, qdrant_manager=qdrant, session_store=store, config=cfg
    )
    app = AMRApplication.__new__(AMRApplication)
    app.config = cfg
    app.session_store = store
    app.engine = engine
    app.qdrant_manager = qdrant
    app.memory_service = service
    return app, store, service


@pytest.fixture
def app(tmp_path):
    application, store, service = _make_app(tmp_path)
    yield application, store
    service.close()
    store.close()


def _insert_memory(
    store,
    memory_id,
    content,
    *,
    project_id="p",
    memory_type="general",
    status="ACTIVE",
    version=1,
    created_at=None,
    updated_at=None,
):
    now = int(time.time())
    created = created_at if created_at is not None else now
    updated = updated_at if updated_at is not None else now
    with store.locked_write_transaction() as conn:
        conn.execute(
            """
            INSERT INTO memories (
                memory_id, qdrant_point_id, content, type, status, project_id,
                source_agent, created_by_agent, updated_by_agent, version,
                projection_class, collection_name, projection_revision,
                created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, 'dsh', 'dsh', 'dsh', ?, 'v3', 'ai_memory', 1, ?, ?);
            """,
            (
                memory_id,
                f"point-{memory_id}",
                content,
                memory_type,
                status,
                project_id,
                version,
                created,
                updated,
            ),
        )


@pytest.mark.asyncio
async def test_overview_counts_and_health(app):
    application, store = app
    now = int(time.time())
    _insert_memory(store, "m1", "active fact one", status="ACTIVE")
    _insert_memory(store, "m2", "legacy lowercase active", status="active")
    _insert_memory(store, "m3", "historical fact", status="HISTORICAL")
    _insert_memory(store, "m4", "legacy superseded", status="superseded", project_id="q")
    _insert_memory(store, "m5", "deleted fact", status="DELETED", project_id="q")

    store.ingest_messages(
        "sess-1", "dsh", "p", [{"message_id": "msg-1", "role": "user", "content": "hi"}]
    )
    store.ingest_messages(
        "sess-2", "dsh", "p", [{"message_id": "msg-2", "role": "user", "content": "there"}]
    )

    with store.locked_write_transaction() as conn:
        conn.execute(
            "INSERT INTO memory_projection_outbox (target_collection, memory_id, projection_revision, status, created_at, updated_at) "
            "VALUES ('ai_memory', 'm1', 1, 'pending', ?, ?);",
            (now - 120, now - 120),
        )
        conn.execute(
            "INSERT INTO memory_projection_outbox (target_collection, memory_id, projection_revision, status, created_at, updated_at) "
            "VALUES ('ai_memory', 'm2', 1, 'done', ?, ?);",
            (now - 60, now - 60),
        )
        conn.execute(
            "INSERT INTO memory_projection_outbox (target_collection, memory_id, projection_revision, status, dead_letter_at, created_at, updated_at) "
            "VALUES ('ai_memory', 'm3', 1, 'dead_letter', ?, ?, ?);",
            (now - 30, now - 30, now - 30),
        )
        conn.execute(
            "INSERT INTO curation_candidates (candidate_id, batch_id, operation, matched_rule_id, state, created_at) "
            "VALUES ('c-pending', 'b', 'EXTRACT', 'COGNITIVE_DISTILL', 'PROPOSED', ?);",
            (now,),
        )
        conn.execute(
            "INSERT INTO curation_candidates (candidate_id, batch_id, operation, matched_rule_id, state, created_at) "
            "VALUES ('c-other', 'b', 'MERGE', 'OTHER_RULE', 'PROPOSED', ?);",
            (now,),
        )

    result = await application.dispatch_admin_rpc("admin.overview", {})

    assert result["version"] == get_version()
    assert result["degraded"] == []
    assert isinstance(result["uptime_seconds"], int)
    assert result["uptime_seconds"] >= 0
    assert result["started_at"] <= result["generated_at"]
    assert result["model"]["state"] == "READY"
    assert result["model"]["ok"] is True
    assert result["sqlite"]["ok"] is True
    assert result["sqlite"]["size_bytes"] > 0
    assert result["db_size_bytes"] >= result["sqlite"]["size_bytes"]
    assert result["qdrant"]["ok"] is True

    assert result["memory_counts"]["total"] == 5
    assert result["memory_counts"]["by_status"] == {
        "ACTIVE": 2,
        "DELETED": 1,
        "HISTORICAL": 2,
    }
    assert result["memory_counts"]["by_project"] == {"p": 3, "q": 2}
    assert result["candidate_counts"]["pending"] == 1
    assert result["outbox_counts"]["by_status"] == {
        "dead_letter": 1,
        "done": 1,
        "pending": 1,
    }
    assert result["outbox_counts"]["total"] == 3
    assert result["outbox_counts"]["oldest_pending_at"] == now - 120
    assert result["outbox_counts"]["oldest_pending_age_seconds"] >= 119
    assert result["session_count"] == 2
    assert result["message_count"] == 2


@pytest.mark.asyncio
async def test_overview_degrades_without_crashing(tmp_path):
    application, store, service = _make_app(
        tmp_path, engine=_ExplodingEngine(), qdrant=_fake_qdrant(healthy=False)
    )
    try:
        _insert_memory(store, "m1", "resilient overview fact")
        result = await application.dispatch_admin_rpc("admin.overview", {})
        assert "model" in result["degraded"]
        assert "qdrant" in result["degraded"]
        assert result["model"]["ok"] is False
        assert result["qdrant"]["ok"] is False
        assert result["memory_counts"]["total"] == 1
    finally:
        service.close()
        store.close()


@pytest.mark.asyncio
async def test_overview_works_with_minimal_app(tmp_path):
    """A partially constructed app (no engine/qdrant/config) still returns data."""
    cfg = AppConfig()
    cfg.storage.sqlite_path = str(tmp_path / "minimal.db")
    store = SessionStore(cfg)
    try:
        _insert_memory(store, "m-min", "minimal overview fact")
        app = AMRApplication.__new__(AMRApplication)
        app.session_store = store
        result = await app.dispatch_admin_rpc("admin.overview", {})
        assert result["memory_counts"]["total"] == 1
        assert "model" in result["degraded"]
        assert "qdrant" in result["degraded"]
        info = await app.dispatch_admin_rpc("admin.system.info", {})
        assert info["version"] == get_version()
        assert info["db_path"].endswith("minimal.db")
    finally:
        store.close()


@pytest.mark.asyncio
async def test_projects_sorted_and_distinct(app):
    application, store = app
    _insert_memory(store, "m1", "one two three", project_id="zeta")
    _insert_memory(store, "m2", "one two four", project_id="alpha")
    store.ingest_messages(
        "s1", "dsh", "beta", [{"message_id": "x", "role": "user", "content": "hello"}]
    )
    result = await application.dispatch_admin_rpc("admin.projects", {})
    assert result["projects"] == ["alpha", "beta", "zeta"]
    assert result["total"] == 3


@pytest.mark.asyncio
async def test_memories_list_filters_and_snippet(app):
    application, store = app
    long_content = "A" * 300
    _insert_memory(store, "long", long_content, project_id="p", memory_type="decision/arch")
    _insert_memory(store, "short", "short note", project_id="q", memory_type="general")
    _insert_memory(store, "legacy", "legacy active row", project_id="p", status="active")

    result = await application.dispatch_admin_rpc(
        "admin.memories.list", {"project_id": "p", "limit": 10, "offset": 0}
    )
    assert result["total"] == 2
    assert result["limit"] == 10 and result["offset"] == 0
    assert {item["memory_id"] for item in result["items"]} == {"long", "legacy"}
    long_item = next(i for i in result["items"] if i["memory_id"] == "long")
    assert long_item["content_snippet"] == "A" * 240
    assert long_item["content_length"] == 300
    assert long_item["content_truncated"] is True
    assert "content" not in long_item
    short_item = next(i for i in result["items"] if i["memory_id"] == "legacy")
    assert short_item["status"] == "ACTIVE"
    assert short_item["content_truncated"] is False

    by_type = await application.dispatch_admin_rpc(
        "admin.memories.list", {"type": "decision/arch"}
    )
    assert [i["memory_id"] for i in by_type["items"]] == ["long"]

    by_status = await application.dispatch_admin_rpc(
        "admin.memories.list", {"status": "active"}
    )
    assert {i["memory_id"] for i in by_status["items"]} == {"long", "short", "legacy"}

    by_query = await application.dispatch_admin_rpc(
        "admin.memories.list", {"q": "short", "project_id": "q"}
    )
    assert [i["memory_id"] for i in by_query["items"]] == ["short"]

    page1 = await application.dispatch_admin_rpc(
        "admin.memories.list", {"limit": 1, "offset": 0}
    )
    page2 = await application.dispatch_admin_rpc(
        "admin.memories.list", {"limit": 1, "offset": 1}
    )
    assert page1["total"] == 3
    assert page1["items"][0]["memory_id"] != page2["items"][0]["memory_id"]


@pytest.mark.asyncio
async def test_memories_list_like_escaping(app):
    application, store = app
    _insert_memory(store, "pct", "100% complete")
    _insert_memory(store, "plain", "nothing special")
    result = await application.dispatch_admin_rpc("admin.memories.list", {"q": "%"})
    assert [i["memory_id"] for i in result["items"]] == ["pct"]


@pytest.mark.asyncio
async def test_memories_list_validation(app):
    application, _ = app
    with pytest.raises(RpcInvalidArgument):
        await application.dispatch_admin_rpc("admin.memories.list", {"limit": 0})
    with pytest.raises(RpcInvalidArgument):
        await application.dispatch_admin_rpc("admin.memories.list", {"limit": 101})
    with pytest.raises(RpcInvalidArgument):
        await application.dispatch_admin_rpc("admin.memories.list", {"limit": True})
    with pytest.raises(RpcInvalidArgument):
        await application.dispatch_admin_rpc("admin.memories.list", {"offset": -1})
    with pytest.raises(RpcInvalidArgument):
        await application.dispatch_admin_rpc("admin.memories.list", {"q": "x" * 201})
    with pytest.raises(RpcInvalidArgument):
        await application.dispatch_admin_rpc("admin.memories.list", {"status": "NOPE"})
    with pytest.raises(RpcInvalidArgument):
        await application.dispatch_admin_rpc("admin.memories.list", {"project_id": 3})


@pytest.mark.asyncio
async def test_memory_detail_full_content_revisions_evidence_audit(app):
    application, store = app
    now = int(time.time())
    _insert_memory(store, "mem-detail", "full detailed memory content")
    with store.locked_write_transaction() as conn:
        conn.execute(
            "INSERT INTO raw_sessions (session_id, agent_id, project_id, started_at) VALUES ('raw-s', 'dsh', 'p', ?);",
            (now,),
        )
        conn.execute(
            "INSERT INTO raw_messages (message_id, session_id, role, content, content_hash, sequence, source_type, is_synthetic, created_at) "
            "VALUES ('raw-m', 'raw-s', 'user', 'the original evidence text', 'hash', 1, 'user_message', 0, ?);",
            (now,),
        )
        conn.execute(
            "INSERT INTO memory_evidence (memory_id, message_id, session_id, evidence_strength, linked_at) "
            "VALUES ('mem-detail', 'raw-m', 'raw-s', 0.9, ?);",
            (now,),
        )
        conn.execute(
            "INSERT INTO memory_revisions (memory_id, version, content, updated_by_agent, updated_at, change_reason) "
            "VALUES ('mem-detail', 1, 'full detailed memory content', 'dsh', ?, 'initial');",
            (now,),
        )
        conn.execute(
            "INSERT INTO memory_audit_log (memory_id, action, operator, detail, timestamp) "
            "VALUES ('mem-detail', 'create', 'dsh', ?, ?);",
            (json.dumps({"status": "ACTIVE"}), now - 5),
        )
    store.record_admin_audit("admin", "admin.memory.update", "mem-detail", {"version": 2})

    result = await application.dispatch_admin_rpc(
        "admin.memories.get", {"memory_id": "mem-detail"}
    )
    assert result["memory"]["memory_id"] == "mem-detail"
    assert result["memory"]["content"] == "full detailed memory content"
    assert result["memory"]["status"] == "ACTIVE"
    assert result["revisions"][0]["version"] == 1
    assert result["revisions"][0]["content"] == "full detailed memory content"
    assert result["evidence"][0]["message_id"] == "raw-m"
    assert result["evidence"][0]["content"] == "the original evidence text"
    assert [row["source"] for row in result["audit"]] == ["admin", "memory"]

    with pytest.raises(RpcNotFound):
        await application.dispatch_admin_rpc("admin.memories.get", {"memory_id": "missing"})


@pytest.mark.asyncio
async def test_sessions_list_and_detail(app):
    application, store = app
    store.ingest_messages(
        "s-a",
        "dsh",
        "p",
        [
            {"message_id": "m1", "role": "user", "content": "first"},
            {"message_id": "m2", "role": "assistant", "content": "second"},
        ],
    )
    store.ingest_messages(
        "s-b", "zcode", "q", [{"message_id": "m3", "role": "user", "content": "third"}]
    )
    store.save_checkpoint(
        "s-a", "dsh", "p", ["done"], in_progress=["pending"], next_steps=["next"]
    )

    listing = await application.dispatch_admin_rpc(
        "admin.sessions.list", {"project_id": "p", "limit": 10}
    )
    assert listing["total"] == 1
    assert listing["items"][0]["session_id"] == "s-a"
    assert listing["items"][0]["message_count"] == 2

    by_agent = await application.dispatch_admin_rpc(
        "admin.sessions.list", {"agent": "zcode"}
    )
    assert [i["session_id"] for i in by_agent["items"]] == ["s-b"]

    detail = await application.dispatch_admin_rpc(
        "admin.sessions.get", {"session_id": "s-a"}
    )
    assert detail["session"]["agent_id"] == "dsh"
    assert [m["message_id"] for m in detail["messages"]] == ["m1", "m2"]
    assert detail["message_count"] == 2
    assert detail["messages_truncated"] is False
    assert detail["checkpoints"][0]["completed"] == ["done"]

    with pytest.raises(RpcNotFound):
        await application.dispatch_admin_rpc("admin.sessions.get", {"session_id": "nope"})


@pytest.mark.asyncio
async def test_audit_list_merges_and_orders(app):
    application, store = app
    now = int(time.time())
    with store.locked_write_transaction() as conn:
        conn.execute(
            "INSERT INTO memory_audit_log (memory_id, action, operator, detail, timestamp) "
            "VALUES ('mem-a', 'create', 'dsh', ?, ?);",
            (json.dumps({"status": "ACTIVE"}), now - 20),
        )
        conn.execute(
            "INSERT INTO memory_audit_log (memory_id, action, operator, detail, timestamp) "
            "VALUES ('mem-b', 'update', 'dsh', ?, ?);",
            (json.dumps({"status": "HISTORICAL"}), now - 10),
        )
    store.record_admin_audit("admin", "admin.memory.update", "mem-a", {"version": 3})

    result = await application.dispatch_admin_rpc("admin.audit.list", {"limit": 10})
    assert result["total"] == 3
    assert [row["source"] for row in result["items"]][0] == "admin"
    assert result["items"][0]["action"] == "admin.memory.update"
    assert result["items"][0]["detail"] == {"version": 3}

    filtered = await application.dispatch_admin_rpc(
        "admin.audit.list", {"memory_id": "mem-a"}
    )
    assert filtered["total"] == 2
    assert {row["source"] for row in filtered["items"]} == {"admin", "memory"}
    assert all(row["memory_id"] in (None, "mem-a") for row in filtered["items"])


@pytest.mark.asyncio
async def test_outbox_summary(app):
    application, store = app
    now = int(time.time())
    with store.locked_write_transaction() as conn:
        for memory_id, status, created in (
            ("m1", "pending", now - 50),
            ("m2", "pending", now - 30),
            ("m3", "done", now),
        ):
            conn.execute(
                "INSERT INTO memory_projection_outbox (target_collection, memory_id, projection_revision, status, created_at, updated_at) "
                "VALUES ('ai_memory', ?, 1, ?, ?, ?);",
                (memory_id, status, created, created),
            )
    result = await application.dispatch_admin_rpc("admin.outbox.summary", {})
    assert result["total"] == 3
    assert result["by_status"]["pending"] == 2
    assert result["by_status"]["done"] == 1
    assert result["oldest_pending_at"] == now - 50
    assert result["oldest_pending_age_seconds"] >= 49

    dead_letters = await application.dispatch_admin_rpc(
        "admin.outbox.dead_letters", {"limit": 10}
    )
    assert dead_letters == {"dead_letters": [], "total": 0}
    replay = await application.dispatch_admin_rpc("admin.outbox.replay", {})
    assert replay["replayed_count"] == 0


@pytest.mark.asyncio
async def test_system_info_masks_secrets(app):
    application, _ = app
    application.config.qdrant.url = (
        "http://user:password@localhost:6333?api_key=url-secret&foo=bar"
    )
    result = await application.dispatch_admin_rpc("admin.system.info", {})
    assert result["version"] == get_version()
    assert result["allowed_agents"] == ["dsh", "system"]
    assert result["denied_agents"] == ["blocked"]
    assert result["collections"] == ["ai_memory", "crypto_standards", "project_docs"]
    assert result["db_path"].endswith("admin-read.db")
    assert result["config"]["qdrant"]["api_key_set"] is True
    assert "api_key" not in result["config"]["qdrant"]
    assert "qdrant-super-secret" not in json.dumps(result)
    assert "url-secret" not in json.dumps(result)
    assert "password" not in json.dumps(result)
    assert "foo=bar" in result["config"]["qdrant"]["url"]
    assert "tokens" not in json.dumps(result).lower()
