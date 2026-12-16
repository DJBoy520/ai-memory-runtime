"""Daemon admin RPC for structured config overrides."""
from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from config.settings import AppConfig
from src.core.session_store import SessionStore
from src.main import AMRApplication
from src.service.memory_service import MemoryService


def _fake_engine():
    return SimpleNamespace(state=SimpleNamespace(value="READY"))


def _fake_qdrant():
    q = SimpleNamespace(is_healthy=lambda: True)
    q.client = SimpleNamespace(get_collections=lambda: SimpleNamespace(collections=[]))
    return q


@pytest.mark.asyncio
async def test_config_get_update_and_live_apply(tmp_path: Path):
    cfg = AppConfig()
    cfg.storage.sqlite_path = str(tmp_path / "db.sqlite")
    store = SessionStore(cfg)
    engine = _fake_engine()
    qdrant = _fake_qdrant()
    service = MemoryService(engine=engine, qdrant_manager=qdrant, session_store=store, config=cfg)
    app = AMRApplication.__new__(AMRApplication)
    app.config = cfg
    app.config_overrides_path = str(tmp_path / "runtime" / "overrides.json")
    app.session_store = store
    app.engine = engine
    app.qdrant_manager = qdrant
    app.memory_service = service

    view = await app.dispatch_admin_rpc("admin.config.get", {})
    assert any(f["key"] == "model.device" for f in view["fields"])

    result = await app.dispatch_admin_rpc(
        "admin.config.update",
        {
            "updates": {
                "search.default_score_threshold": 0.61,
                "model.max_token_length": 2048,
            },
            "actor": "admin",
        },
    )
    assert "search.default_score_threshold" in result["updated"]
    assert "model.max_token_length" in result["restart_required"]
    assert cfg.search.default_score_threshold == 0.61
    assert service.config.search.default_score_threshold == 0.61
    saved = json.loads(Path(app.config_overrides_path).read_text())
    assert saved["search"]["default_score_threshold"] == 0.61
    assert saved["model"]["max_token_length"] == 2048
    assert cfg.model.max_token_length == 8192
    view2 = await app.dispatch_admin_rpc("admin.config.get", {})
    fields = {f["key"]:f for f in view2["fields"]}
    assert fields["model.max_token_length"]["effective"] == 8192
    assert fields["model.max_token_length"]["value"] == 2048
    assert fields["model.max_token_length"]["pending"]
    assert not fields["search.default_score_threshold"]["pending"]
    assert view2["restart_required"] == ["model.max_token_length"]
    assert view2["version"] > view["version"]
    with pytest.raises(ValueError, match="version"):
        await app.dispatch_admin_rpc("admin.config.update", {
            "updates":{"model.max_token_length": 1024}, "expected_version": view["version"]})
    reverted = await app.dispatch_admin_rpc("admin.config.update", {
        "updates":{"model.max_token_length": 8192}, "expected_version": view2["version"]})
    assert not reverted["restart_required"]
    service.close()
    store.close()


@pytest.mark.asyncio
async def test_config_update_rejects_readonly_and_secret_masking(tmp_path: Path):
    cfg = AppConfig()
    cfg.storage.sqlite_path = str(tmp_path / "db.sqlite")
    store = SessionStore(cfg)
    service = MemoryService(engine=_fake_engine(), qdrant_manager=_fake_qdrant(), session_store=store, config=cfg)
    app = AMRApplication.__new__(AMRApplication)
    app.config = cfg
    app.config_overrides_path = str(tmp_path / "overrides.json")
    app.session_store = store
    app.engine = _fake_engine()
    app.qdrant_manager = _fake_qdrant()
    app.memory_service = service
    with pytest.raises(Exception):
        await app.dispatch_admin_rpc("admin.config.update", {"updates": {"storage.sqlite_path": "/tmp/x"}, "actor": "admin"})
    view = await app.dispatch_admin_rpc("admin.config.get", {})
    secret = next(f for f in view["fields"] if f["key"] == "qdrant.api_key")
    assert secret["value"] is None
    service.close()
    store.close()
