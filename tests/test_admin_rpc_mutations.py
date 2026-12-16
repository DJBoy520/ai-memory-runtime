"""Admin write-path tests: memory CAS updates, candidate reject, audit table."""
import json
import time
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest

from config.settings import AppConfig
from src.core.errors import VersionConflictError
from src.core.session_store import SessionStore
from src.interfaces.ipc.errors import RpcInvalidArgument
from src.main import AMRApplication
from src.service.memory_service import MemoryService


def _fake_engine():
    return SimpleNamespace(state=SimpleNamespace(value="READY"))


def _fake_qdrant():
    q = SimpleNamespace(is_healthy=lambda: True)
    q.client = SimpleNamespace(get_collections=lambda: SimpleNamespace(collections=[]))
    return q


def _make_app(tmp_path):
    cfg = AppConfig()
    cfg.storage.sqlite_path = str(tmp_path / "admin-write.db")
    cfg.server.allowed_agents = ["dsh", "system"]
    store = SessionStore(cfg)
    engine = _fake_engine()
    qdrant = _fake_qdrant()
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


def _insert_candidate(store, candidate_id, *, project_id="p", session_id="sess-r", message_id="msg-r", content="Release version is 2.3.0", state="PROPOSED", operation="EXTRACT"):
    now = int(time.time())
    with store.locked_write_transaction() as conn:
        conn.execute(
            """
            INSERT INTO curation_candidates (
                candidate_id, batch_id, session_window_json, operation, matched_rule_id,
                content, evidence_source_ids, extracted_spans, state, llm_confidence,
                rationale, model_name, prompt_version, created_at
            ) VALUES (?, 'batch', ?, ?, 'COGNITIVE_DISTILL', ?, ?, ?, ?, 0.87, 'source is explicit', 'test-model', 'v1', ?);
            """,
            (
                candidate_id,
                json.dumps({"session_ids": [session_id]}),
                operation,
                content,
                json.dumps([message_id]),
                json.dumps([{"message_id": message_id, "span": content}]),
                state,
                now,
            ),
        )


def _seed_review_session(store):
    store.ingest_messages(
        "sess-r",
        "dsh",
        "p",
        [{"message_id": "msg-r", "role": "user", "content": "Release version is 2.3.0"}],
    )


@pytest.mark.asyncio
async def test_memory_update_validation_and_cas(app):
    application, store = app
    store.create_memory_v3(
        memory_id="mem-upd",
        content="original content is long enough",
        project_id="p",
        created_by_agent="dsh",
    )

    valid = {
        "memory_id": "mem-upd",
        "content": "updated content is long enough",
        "expected_version": 1,
        "change_reason": "admin correction",
        "actor": "admin",
    }

    cases = [
        {k: v for k, v in valid.items() if k != "expected_version"},
        {k: v for k, v in valid.items() if k != "change_reason"},
        {**valid, "expected_version": 0},
        {**valid, "expected_version": "1"},
        {**valid, "content": "   "},
        {**valid, "content": "tiny"},
        {**valid, "change_reason": "   "},
        {**valid, "actor": 123},
    ]
    for params in cases:
        with pytest.raises(RpcInvalidArgument):
            await application.dispatch_admin_rpc("admin.memories.update", params)

    assert store.get_memory("mem-upd")["version"] == 1

    with pytest.raises(VersionConflictError):
        await application.dispatch_admin_rpc(
            "admin.memories.update", {**valid, "expected_version": 99}
        )
    assert store.get_memory("mem-upd")["version"] == 1

    result = await application.dispatch_admin_rpc("admin.memories.update", valid)
    assert result["memory_id"] == "mem-upd"
    assert result["version"] == 2
    stored = store.get_memory("mem-upd")
    assert stored["version"] == 2
    assert stored["content"] == "updated content is long enough"
    revisions = store.get_memory_revisions("mem-upd")
    assert revisions[-1]["version"] == 2
    assert revisions[-1]["change_reason"] == "admin correction"

    with store._lock:
        admin_rows = [
            dict(r)
            for r in store.get_connection()
            .execute("SELECT actor, action, target, detail FROM admin_audit_log;")
            .fetchall()
        ]
    assert len(admin_rows) == 1
    assert admin_rows[0]["actor"] == "admin"
    assert admin_rows[0]["action"] == "admin.memory.update"
    assert admin_rows[0]["target"] == "mem-upd"
    detail = json.loads(admin_rows[0]["detail"])
    assert detail["version"] == 2
    assert "updated content is long enough" not in admin_rows[0]["detail"]


@pytest.mark.asyncio
async def test_memory_status_and_delete_record_actor(app):
    application, store = app
    store.create_memory_v3(
        memory_id="mem-life", content="lifecycle target content", project_id="p"
    )
    status_result = await application.dispatch_admin_rpc(
        "admin.memories.status",
        {"memory_id": "mem-life", "status": "PENDING_VERIFY", "actor": "admin"},
    )
    assert status_result["current_status"] == "PENDING_VERIFY"
    assert store.get_memory("mem-life")["status"] == "PENDING_VERIFY"

    with pytest.raises(RpcInvalidArgument):
        await application.dispatch_admin_rpc(
            "admin.memories.status",
            {"memory_id": "mem-life", "status": "HISTORICAL", "actor": "admin"},
        )

    delete_result = await application.dispatch_admin_rpc(
        "admin.memories.delete",
        {"memory_id": "mem-life", "reason": "obsolete by decision", "actor": "admin"},
    )
    assert delete_result["current_status"] == "DELETED"
    assert store.get_memory("mem-life")["status"] == "DELETED"

    with store._lock:
        operators = {
            row["operator"]
            for row in store.get_connection()
            .execute("SELECT operator FROM memory_audit_log WHERE memory_id = 'mem-life';")
            .fetchall()
        }
        actions = [
            row["action"]
            for row in store.get_connection()
            .execute("SELECT action FROM admin_audit_log ORDER BY id ASC;")
            .fetchall()
        ]
    assert "admin" in operators
    assert actions == ["admin.memory.status", "admin.memory.delete"]


@pytest.mark.asyncio
async def test_memory_status_archived_alias_returns_canonical(app):
    application, store = app
    store.create_memory_v3(
        memory_id="mem-arch", content="archive target content", project_id="p"
    )
    result = await application.dispatch_admin_rpc(
        "admin.memories.status",
        {"memory_id": "mem-arch", "status": "archived", "actor": "admin"},
    )
    assert result["current_status"] == "HISTORICAL"
    assert store.get_memory("mem-arch")["status"] == "HISTORICAL"


@pytest.mark.asyncio
async def test_candidate_list_fields_and_reject_idempotent(app):
    application, store = app
    _seed_review_session(store)
    _insert_candidate(store, "cand-1")

    listing = await application.dispatch_admin_rpc(
        "admin.candidates.list", {"project_id": "p", "limit": 10}
    )
    assert listing["results_truncated"] is False
    assert [c["candidate_id"] for c in listing["candidates"]] == ["cand-1"]
    candidate = listing["candidates"][0]
    assert candidate["llm_confidence"] == 0.87
    assert candidate["rationale"] == "source is explicit"
    assert candidate["model_name"] == "test-model"
    assert candidate["prompt_version"] == "v1"
    assert candidate["created_at"] is not None
    assert len(candidate["evidence_digest"]) == 64

    with pytest.raises(ValueError):
        await application.dispatch_admin_rpc(
            "admin.candidates.reject",
            {"candidate_id": "cand-1", "project_id": "other", "reason": "nope"},
        )
    with store._lock:
        assert store.get_connection().execute(
            "SELECT state FROM curation_candidates WHERE candidate_id = 'cand-1';"
        ).fetchone()["state"] == "PROPOSED"

    result = await application.dispatch_admin_rpc(
        "admin.candidates.reject",
        {"candidate_id": "cand-1", "project_id": "p", "reason": "not durable"},
    )
    assert result == {
        "candidate_id": "cand-1",
        "status": "REJECTED",
        "rejection_reason": "not durable",
        "processed_at": result["processed_at"],
    }
    with store._lock:
        row = store.get_connection().execute(
            "SELECT state, rejection_reason, processed_at FROM curation_candidates WHERE candidate_id = 'cand-1';"
        ).fetchone()
        assert row["state"] == "REJECTED"
        assert row["rejection_reason"] == "not durable"
        assert row["processed_at"] is not None
        assert store.get_connection().execute("SELECT COUNT(*) FROM memories;").fetchone()[0] == 0

    replay = await application.dispatch_admin_rpc(
        "admin.candidates.reject",
        {"candidate_id": "cand-1", "project_id": "p", "reason": "different reason"},
    )
    assert replay["status"] == "REJECTED"
    assert replay["idempotent_replay"] is True
    assert replay["rejection_reason"] == "not durable"

    with store._lock:
        admin_actions = [
            row["action"]
            for row in store.get_connection()
            .execute("SELECT action FROM admin_audit_log ORDER BY id ASC;")
            .fetchall()
        ]
    assert admin_actions == ["admin.candidate.reject"]


@pytest.mark.asyncio
async def test_candidate_reject_applied_and_approve_flow(app):
    application, store = app
    _seed_review_session(store)
    _insert_candidate(store, "cand-ok")

    listing = await application.dispatch_admin_rpc(
        "admin.candidates.list", {"project_id": "p"}
    )
    digest = listing["candidates"][0]["evidence_digest"]
    approved = await application.dispatch_admin_rpc(
        "admin.candidates.approve",
        {
            "candidate_id": "cand-ok",
            "project_id": "p",
            "evidence_digest": digest,
            "actor": "admin",
        },
    )
    assert approved["status"] == "APPLIED"
    assert store.get_memory(approved["memory_id"]) is not None

    with pytest.raises(ValueError, match="applied"):
        await application.dispatch_admin_rpc(
            "admin.candidates.reject",
            {"candidate_id": "cand-ok", "project_id": "p", "reason": "late"},
        )

    # Replay of approve is idempotent and does not produce a duplicate audit row.
    replay = await application.dispatch_admin_rpc(
        "admin.candidates.approve",
        {
            "candidate_id": "cand-ok",
            "project_id": "p",
            "evidence_digest": digest,
            "actor": "admin",
        },
    )
    assert replay["idempotent_replay"] is True
    with store._lock:
        audit_count = store.get_connection().execute(
            "SELECT COUNT(*) FROM admin_audit_log WHERE action = 'admin.candidate.approve';"
        ).fetchone()[0]
    assert audit_count == 1


@pytest.mark.asyncio
async def test_candidate_approve_digest_validation(app):
    application, store = app
    _seed_review_session(store)
    _insert_candidate(store, "cand-digest")
    listing = await application.dispatch_admin_rpc(
        "admin.candidates.list", {"project_id": "p"}
    )
    digest = listing["candidates"][0]["evidence_digest"]

    with pytest.raises(RpcInvalidArgument):
        await application.dispatch_admin_rpc(
            "admin.candidates.approve",
            {"candidate_id": "cand-digest", "project_id": "p"},
        )
    with pytest.raises(RpcInvalidArgument):
        await application.dispatch_admin_rpc(
            "admin.candidates.approve",
            {
                "candidate_id": "cand-digest",
                "project_id": "p",
                "evidence_digest": digest.upper(),
            },
        )
    with pytest.raises(ValueError, match="evidence changed"):
        await application.dispatch_admin_rpc(
            "admin.candidates.approve",
            {
                "candidate_id": "cand-digest",
                "project_id": "p",
                "evidence_digest": "0" * 64,
            },
        )


@pytest.mark.asyncio
async def test_candidate_reject_requires_reason(app):
    application, store = app
    _seed_review_session(store)
    _insert_candidate(store, "cand-reason")
    with pytest.raises(RpcInvalidArgument):
        await application.dispatch_admin_rpc(
            "admin.candidates.reject",
            {"candidate_id": "cand-reason", "project_id": "p"},
        )
    with pytest.raises(RpcInvalidArgument):
        await application.dispatch_admin_rpc(
            "admin.candidates.reject",
            {"candidate_id": "cand-reason", "project_id": "p", "reason": "  "},
        )
    with pytest.raises(RpcInvalidArgument):
        await application.dispatch_admin_rpc(
            "admin.candidates.reject",
            {"candidate_id": "cand-reason", "project_id": "p", "reason": "x" * 1001},
        )


def test_admin_audit_sanitizes_and_limits_detail(tmp_path):
    db_path = str(tmp_path / "audit.db")
    store = SessionStore(db_path=db_path)
    try:
        record = store.record_admin_audit(
            "admin",
            "admin.memory.update",
            "mem-x",
            {
                "version": 2,
                "content": "SECRET MEMORY BODY",
                "token": "SECRET-TOKEN",
                "api_key": "SECRET-KEY",
                "nested": {"password": "pw", "ok": 1},
            },
        )
        assert record["detail"] == {"version": 2, "nested": {"ok": 1}}
        with store._lock:
            row = store.get_connection().execute(
                "SELECT actor, action, target, detail FROM admin_audit_log WHERE id = ?;",
                (record["id"],),
            ).fetchone()
        assert row["actor"] == "admin"
        assert row["action"] == "admin.memory.update"
        assert row["target"] == "mem-x"
        assert "SECRET" not in row["detail"]
        assert json.loads(row["detail"]) == {"version": 2, "nested": {"ok": 1}}

        huge = {f"k{i}": "x" * 500 for i in range(20)}
        record2 = store.record_admin_audit("admin", "admin.test", "mem-y", huge)
        encoded = json.dumps(record2["detail"])
        assert len(encoded.encode("utf-8")) <= 4096
        assert record2["detail"]["truncated"] is True
    finally:
        store.close()


def test_admin_audit_table_idempotent_across_reopen(tmp_path):
    db_path = str(tmp_path / "reopen.db")
    first = SessionStore(db_path=db_path)
    try:
        with first._lock:
            columns = [
                row["name"]
                for row in first.get_connection().execute("PRAGMA table_info(admin_audit_log);")
            ]
            indexes = [
                row["name"]
                for row in first.get_connection().execute("PRAGMA index_list(admin_audit_log);")
            ]
        assert columns == ["id", "actor", "action", "target", "detail", "created_at"]
        assert "idx_admin_audit_created" in indexes
        first.record_admin_audit("admin", "admin.first", "x", {"a": 1})
    finally:
        first.close()

    second = SessionStore(db_path=db_path)
    try:
        second.record_admin_audit("admin", "admin.second", "y", {"b": 2})
        with second._lock:
            rows = second.get_connection().execute(
                "SELECT action FROM admin_audit_log ORDER BY id ASC;"
            ).fetchall()
        assert [row["action"] for row in rows] == ["admin.first", "admin.second"]
    finally:
        second.close()


def test_reject_candidate_is_atomic_and_idempotent_under_concurrency(tmp_path):
    db_path = str(tmp_path / "reject-concurrent.db")
    store = SessionStore(db_path=db_path)
    try:
        _seed_review_session(store)
        _insert_candidate(store, "cand-concurrent")
        from src.service.candidate_review import reject_candidate

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(
                pool.map(
                    lambda _: reject_candidate(
                        store, "cand-concurrent", "p", "concurrent reject", "admin"
                    ),
                    range(2),
                )
            )
        assert all(result["status"] == "REJECTED" for result in results)
        assert sorted(bool(result.get("idempotent_replay")) for result in results) == [
            False,
            True,
        ]
        with store._lock:
            assert store.get_connection().execute(
                "SELECT COUNT(*) FROM memories;"
            ).fetchone()[0] == 0
    finally:
        store.close()


@pytest.mark.asyncio
async def test_audit_rpc_reports_storage_failure(app, monkeypatch):
    application, store = app

    def unavailable(*args):
        raise OSError("disk full")

    monkeypatch.setattr(store, "record_admin_audit", unavailable)
    result = await application.dispatch_admin_rpc(
        "admin.audit.record", {"action": "admin.agent.update", "target": "example"})
    assert result == {"status": "failed"}
