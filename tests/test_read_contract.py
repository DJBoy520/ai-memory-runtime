"""AMR read-contract checks. Run from repository root with python -m pytest -q PATH.
Uses synthetic records, an in-memory Qdrant and temporary SQLite. No daemon needed.
"""
import asyncio
from src.interfaces.ipc.errors import RpcError
from unittest.mock import patch
import pytest
from qdrant_client import QdrantClient, models
from config.settings import AppConfig
from src.core.qdrant import QdrantManager
from src.core.session_store import SessionStore
from src.service.memory_service import MemoryService

class Encoder:
    async def embed(self, queries):
        return [[1.0] + [0.0] * 1023 for _ in queries]


@pytest.fixture
def service(tmp_path):
    cfg = AppConfig(storage={"sqlite_path": str(tmp_path/"demo.db")},
                    qdrant={"collections": ["ai_memory", "crypto_standards"]})
    store = SessionStore(config=cfg)
    client = QdrantClient(":memory:")
    QdrantManager.reset_instance()
    manager = QdrantManager(config=cfg.qdrant, client=client)
    svc = MemoryService(Encoder(), manager, store, cfg)
    try:
        for idx, (collection, extra) in enumerate([
            ("ai_memory", {"type": "decision/export", "status": "ACTIVE"}),
            ("ai_memory", {"type": "design/storage", "status": "ACTIVE"}),
            ("crypto_standards", {"standard_status": "withdrawn", "verified": True}),
        ], 1):
            payload = dict(memory_id=f"mem_20261216_{idx:06d}", content="synthetic",
                           project_id="demo", created_at=100+idx, version=1, **extra)
            if collection == "ai_memory":
                store.create_memory_v3(**{k: payload[k] for k in ("memory_id", "content", "type", "project_id")})
                with store.locked_write_transaction() as conn:
                    conn.execute("UPDATE memories SET created_at=? WHERE memory_id=?",
                                 (payload["created_at"], payload["memory_id"]))
            client.upsert(collection, [models.PointStruct(
                id=idx, vector=[1.0]+[0.0]*1023, payload=payload)])
        yield svc
    finally:
        svc.close()
        store.close()
        QdrantManager.reset_instance()


def search(service, query="", **kwargs):
    return asyncio.run(service.memory_search(query=query, project_id="demo", **kwargs))


def test_semantic_time_control(service):
    assert search(service, "example", time_to=90)["total"] == 0
    assert search(service, "example", time_from=90)["total"] == 2


def test_exact_id_obeys_cutoff(service):
    assert search(service, "mem_20261216_000001", time_to=90)["total"] == 0


def test_browse_type(service):
    result = search(service, type="decision/export", time_from=90)
    assert [r["type"] for r in result["results"]] == ["decision/export"]


def test_browse_status(service):
    assert search(service, status="HISTORICAL", time_from=90)["total"] == 0


def test_browse_withdrawn(service):
    assert search(service, collection_name="crypto_standards", time_from=90)["total"] == 0


def test_failed_search_is_distinguishable_from_zero_hits(service):
    with patch.object(service.qdrant, "search_points", side_effect=TimeoutError("synthetic")):
        with pytest.raises(RpcError) as caught:
            search(service, "example", time_to=90)
    assert caught.value.error_code == "SEARCH_UNAVAILABLE"


def test_partial_failure_keeps_other_collection(service):
    original = service.qdrant.search_points

    def fail_standards(**kwargs):
        if kwargs["collection_name"] == "crypto_standards":
            raise TimeoutError("synthetic")
        return original(**kwargs)

    with patch.object(service.qdrant, "search_points", side_effect=fail_standards):
        result = search(service, "example", collections=["ai_memory", "crypto_standards"])
    assert result["total"] == 2
    assert result["partial"] and result["failed_collections"] == ["crypto_standards"]


def test_explicit_obsolete_and_wildcard(service):
    assert search(service, collection_name="crypto_standards", time_from=90, include_obsolete=True)["total"] == 1
    assert search(service, type="decision/*", time_from=90)["total"] == 1
    assert search(service, type="dec/*", time_from=90)["total"] == 0


def test_custom_primary_maps_logical_collection(service):
    config = AppConfig(qdrant={"collections": ["ai_memory_exp"]})
    service.qdrant.ensure_collection("ai_memory_exp")
    custom = MemoryService(Encoder(), service.qdrant, service.session_store, config)
    try:
        created = asyncio.run(custom.memory_create("isolated decision", project_id="demo", collection_name="ai_memory"))
        assert created["collection_name"] == "ai_memory_exp"
        for name in (None, "ai_memory"):
            assert search(custom, "example", collection_name=name)["total"] == 0
    finally:
        custom.close()


MID = "mem_20261216_000001"


def test_new_commit_exact_and_browse_need_no_model_or_index(service):
    created = asyncio.run(service.memory_create("Not indexed yet", project_id="demo"))
    mid = created["memory_id"]
    with patch.object(service.engine, "embed", side_effect=TimeoutError()), \
         patch.object(service.qdrant.client, "scroll", side_effect=TimeoutError()):
        assert search(service, mid)["results"][0]["content"] == "Not indexed yet"
        assert search(service, time_from=103)["results"][0]["memory_id"] == mid
        assert search(service, "mem_20261216_ffffff")["total"] == 0


def test_stale_vector_never_returns_old_text_or_assigns_its_score_to_new_text(service):
    asyncio.run(service.memory_update(memory_id=MID, content="New committed decision",
                                      change_reason="change", expected_version=1))
    res = search(service, "example")
    assert MID not in {r["memory_id"] for r in res["results"]}
    assert res["discarded_candidates"] == 1
    assert search(service, MID)["results"][0]["content"] == "New committed decision"
    assert search(service, time_to=101)["results"][0]["version"] == 2


def test_status_change_and_orphan_are_suppressed_before_projection(service):
    asyncio.run(service.memory_delete(memory_id=MID, reason="remove"))
    assert search(service, MID)["total"] == 0
    assert search(service, "example")["total"] == 1
    assert search(service, time_from=90, status="DELETED")["results"][0]["memory_id"] == MID
    service.qdrant.client.set_payload("ai_memory", payload={"memory_id":"mem_20261216_fffffa"}, points=[2])
    assert search(service, "example")["total"] == 0


@pytest.mark.parametrize("change", [
    {"content": "different body"}, {"projection_revision": 7}, {"version": 3}
])
def test_vector_mismatch_is_dropped(service, change):
    service.qdrant.client.set_payload("ai_memory", payload=change, points=[1])
    assert [i["memory_id"] for i in search(service, "example")["results"]] == ["mem_20261216_000002"]


def test_semantic_results_recheck_scope_and_load_canonical_metadata_in_one_query(service):
    with service.session_store.locked_write_transaction() as conn:
        conn.execute("UPDATE memories SET project_id='other' WHERE memory_id=?", (MID,))
        conn.execute("UPDATE memories SET subject='actual' WHERE project_id='demo'")
    sql = []
    conn.set_trace_callback(sql.append)
    try:
        result = search(service, "example")
    finally:
        conn.set_trace_callback(None)
    assert [i["subject"] for i in result["results"]] == ["actual"]
    assert len([s for s in sql if "FROM memories" in s]) == 1


def test_browse_cursor_ties_reapply_filters(service):
    with service.session_store.locked_write_transaction() as conn:
        conn.execute("UPDATE memories SET created_at=101")
    first = search(service, time_from=100, limit=1)
    assert first["results"][0]["memory_id"] == "mem_20261216_000002"
    second = search(service, time_from=100, limit=1, cursor=first["next_cursor"])
    assert second["results"][0]["memory_id"] == MID
    assert not second.get("next_cursor")
    with pytest.raises(RpcError):
        search(service, time_from=100, limit=1, cursor="broken")
    with pytest.raises(RpcError):
        search(service, "example", cursor=first["next_cursor"])


def test_standards_do_not_need_local_rows_and_keep_distinct_chunks(service):
    for idx in [1, 2]:
        service.qdrant.client.upsert("crypto_standards", [models.PointStruct(
            id=idx, vector=[1.0]+[0.0]*1023,
            payload={"project_id": "demo", "standard_id": "A", "text": "standard",
                     "created_at": 112, "chunk_idx": idx}
        )])
    for params in [{"query": "example"}, {"time_from": 90}]:
        hits = search(service, collection_name="crypto_standards", **params)["results"]
        assert sorted(r["chunk_idx"] for r in hits) == [1, 2]


@pytest.mark.parametrize("name", ["crypto_standards", "project_docs", " "])
def test_document_collection_cannot_be_primary_memory(name):
    with pytest.raises(ValueError, match="primary"):
        AppConfig(qdrant={"collections": [name]})


def test_delete_visible_before_projection(service):
    mid = "mem_20261216_000001"
    with service.session_store.locked_write_transaction() as conn:
        conn.execute("UPDATE memories SET status='DELETED' WHERE memory_id=?", (mid,))
    for query, filters in [(mid, {}), ("synthetic", {}), ("", {"time_from": 1})]:
        hits = search(service, query, **filters)["results"]
        assert mid not in {item["memory_id"] for item in hits}
