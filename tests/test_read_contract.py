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


def test_delete_visible_before_projection(service):
    mid = "mem_20261216_000001"
    with service.session_store.locked_write_transaction() as conn:
        conn.execute("UPDATE memories SET status='DELETED' WHERE memory_id=?", (mid,))
    for query, filters in [(mid, {}), ("synthetic", {}), ("", {"time_from": 1})]:
        hits = search(service, query, **filters)["results"]
        assert mid not in {item["memory_id"] for item in hits}
