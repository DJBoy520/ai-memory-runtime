from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from threading import Event
from unittest.mock import Mock

import pytest

from config.settings import AppConfig
from src import config_runtime as runtime
from src.core.qdrant import QdrantManager
from src.core.session_store import SessionStore
from src.interfaces.ipc.server import DualUDSServer


@pytest.fixture
def app(tmp_path, monkeypatch):
    cfg = AppConfig(storage={"sqlite_path": str(tmp_path / "sessions.db")})
    db = SessionStore(config=cfg)
    QdrantManager.reset_instance()
    client = Mock()
    monkeypatch.setattr("src.core.qdrant.QdrantClient", Mock(return_value=client))
    q = QdrantManager(config=cfg.qdrant, auto_init_collections=False)
    try:
        yield SimpleNamespace(config=cfg, config_overrides_path=tmp_path / "config.json",
                              session_store=db, server=DualUDSServer(config=cfg),
                              qdrant_manager=q, engine=SimpleNamespace(max_batch=16, max_queue_size=64))
    finally:
        QdrantManager.reset_instance()
        db.close()


def test_running_limits_and_deferred_device(app):
    result = runtime.update_runtime_config(app, {
        "storage.busy_timeout": 875, "storage.idempotency_retention_days": 15,
        "server.drain_timeout_seconds": 2.5, "server.max_request_bytes": 123456,
        "model.max_batch": 12, "model.max_queue_size": 25, "model.device": "cuda"})
    assert result["restart_required"] == ["model.device"]
    assert app.config.model.device == "cpu"
    assert app.engine.max_batch == 12 and app.engine.max_queue_size == 25
    assert app.config.storage.idempotency_retention_days == 15
    assert app.session_store._get_connection().execute("PRAGMA busy_timeout").fetchone()[0] == 875
    for server in (app.server.business_server, app.server.admin_server):
        assert server.max_request_bytes == 123456 and server.drain_timeout == 2.5


def test_unavailable_client_does_not_publish_or_persist_changes(app, monkeypatch):
    candidate = Mock()
    candidate.get_collections.side_effect = OSError("private-key")
    monkeypatch.setattr("src.core.qdrant.QdrantClient", Mock(return_value=candidate))
    with pytest.raises(ValueError, match="Qdrant") as error:
        runtime.update_runtime_config(app, {"qdrant.timeout": 3, "storage.busy_timeout": 4444})
    assert "private-key" not in str(error.value)
    assert not app.config_overrides_path.exists()
    assert app.session_store.busy_timeout == 5000
    assert app.qdrant_manager.timeout == 10
    candidate.close.assert_called_once()


def test_qdrant_swap_drains_inflight_request(app, monkeypatch):
    old = app.qdrant_manager._client
    started, finish = Event(), Event()
    old.get_collections.side_effect = lambda: (started.set(), finish.wait(5))
    new = Mock()
    factory = Mock(return_value=new)
    monkeypatch.setattr("src.core.qdrant.QdrantClient", factory)
    with ThreadPoolExecutor(1) as pool:
        request = pool.submit(app.qdrant_manager.is_healthy)
        assert started.wait(2)
        try:
            result = runtime.update_runtime_config(app, {"qdrant.timeout": 4, "qdrant.prefer_grpc": False})
            assert not result["restart_required"]
            assert factory.call_args.kwargs["prefer_grpc"] is False
            assert factory.call_args.kwargs["timeout"] == 4
            assert app.qdrant_manager.is_healthy()
            old.close.assert_not_called()
        finally:
            finish.set()
        assert request.result()
    old.close.assert_called_once()
    new.close.assert_not_called()


def test_failed_disk_commit_rolls_back_runtime(app, monkeypatch):
    candidate = Mock()
    monkeypatch.setattr("src.core.qdrant.QdrantClient", Mock(return_value=candidate))
    monkeypatch.setattr(runtime, "_atomic_write_json", Mock(side_effect=OSError("disk full")))
    with pytest.raises(OSError):
        runtime.update_runtime_config(app, {"storage.busy_timeout": 900, "model.max_batch": 2,
                                            "qdrant.timeout": 2, "search.default_score_threshold": .8})
    assert app.engine.max_batch == 16
    assert app.config.search.default_score_threshold is None
    assert app.session_store._get_connection().execute("PRAGMA busy_timeout").fetchone()[0] == 5000
    candidate.close.assert_called_once()


def test_version_race_has_one_winner(app):
    def write(val):
        try:
            return runtime.update_runtime_config(app, {"storage.busy_timeout": val}, 1)
        except ValueError:
            return None
    with ThreadPoolExecutor(2) as pool:
        results = list(pool.map(write, [601, 602]))
    assert sum(bool(i) for i in results) == 1
    assert runtime.read_overrides(app.config_overrides_path)["storage"]["busy_timeout"] == app.session_store.busy_timeout
