"""Agent registry CRUD, hashing, migration and hot lookup tests."""
from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from src.agent_access import registry_store as rs
from src.agent_access.registry_auth import RegistryTokenAuthenticator
from src.interfaces.ipc.auth import authorize_agent
from config.settings import AppConfig


def test_create_hash_list_rotate_delete(tmp_path: Path) -> None:
    path = tmp_path / "agents" / "registry.json"
    agent, token = rs.create_agent("demo_agent", ["memory_search", "memory_get"], path=path)
    assert agent["agent_id"] == "demo_agent"
    assert len(token) >= 32
    raw = path.read_text(encoding="utf-8")
    assert token not in raw
    assert "token_hash" in raw
    assert os.stat(path).st_mode & 0o777 == 0o600
    assert rs.get_agent("demo_agent", path)["token_hint"] == token[-4:]

    agents = rs.list_agents(path)
    assert len(agents) == 1 and agents[0]["tool_count"] == 2

    rotated, new_token = rs.rotate_token("demo_agent", path)
    assert new_token != token
    assert rotated["token_hint"] == new_token[-4:]
    assert new_token not in path.read_text(encoding="utf-8")

    rs.delete_agent("demo_agent", path)
    assert rs.list_agents(path) == []


def test_duplicate_and_unknown_rejected(tmp_path: Path) -> None:
    path = tmp_path / "registry.json"
    rs.create_agent("demo", ["memory_search"], path=path)
    with pytest.raises(rs.RegistryError):
        rs.create_agent("demo", ["memory_get"], path=path)
    with pytest.raises(rs.RegistryError):
        rs.create_agent("system", ["memory_search"], path=path)
    with pytest.raises(rs.RegistryError):
        rs.create_agent("Bad ID", ["memory_search"], path=path)
    with pytest.raises(rs.RegistryError):
        rs.create_agent("bad_tool", ["not_a_tool"], path=path)


def test_migrate_credentials_hashes_tokens(tmp_path: Path) -> None:
    credentials = tmp_path / "credentials.json"
    token = "a" * 43
    credentials.write_text(json.dumps({token: {"agent_id": "legacy", "tools": ["memory_search"]}}))
    os.chmod(credentials, 0o600)
    path = tmp_path / "registry.json"
    agents = rs.migrate_credentials(credentials, path)
    assert agents[0]["agent_id"] == "legacy"
    assert token not in path.read_text(encoding="utf-8")
    auth = RegistryTokenAuthenticator(str(path))
    assert auth.authenticate(token).agent_id == "legacy"


def test_authenticator_hot_disable_and_rotate(tmp_path: Path) -> None:
    path = tmp_path / "registry.json"
    agent, token = rs.create_agent("hot", ["memory_search"], path=path)
    auth = RegistryTokenAuthenticator(str(path), refresh_seconds=0)
    assert auth.authenticate(token).agent_id == "hot"
    rs.set_enabled("hot", False, path=path)
    assert auth.authenticate(token) is None
    rs.set_enabled("hot", True, path=path)
    assert auth.authenticate(token).agent_id == "hot"
    _, new_token = rs.rotate_token("hot", path)
    assert auth.authenticate(token) is None
    assert auth.authenticate(new_token).agent_id == "hot"


def test_daemon_authorization_uses_registry(tmp_path: Path, monkeypatch) -> None:
    path = tmp_path / "registry.json"
    _, token = rs.create_agent("gateway_agent", ["memory_search"], path=path)
    monkeypatch.setenv("AMR_AGENT_REGISTRY_FILE", str(path))
    monkeypatch.delenv("AMR_AGENT_CREDENTIALS_FILE", raising=False)
    cfg = AppConfig()
    cfg.server.allowed_agents = ["system"]
    assert authorize_agent(cfg, {"agent_id": "gateway_agent"})[0] == "gateway_agent"
    rs.set_enabled("gateway_agent", False, path=path)
    # The hot-path cache is bounded; wait it out before asserting a deny.
    import time
    time.sleep(0.3)
    with pytest.raises(Exception):
        authorize_agent(cfg, {"agent_id": "gateway_agent"})


def test_import_export_roundtrip_uses_hash_not_plaintext(tmp_path: Path) -> None:
    path = tmp_path / "registry.json"
    agent, token = rs.create_agent("one", ["memory_search"], path=path)
    exported = rs.export_registry(path)
    exported_text = json.dumps(exported)
    assert token not in exported_text
    assert "token_hash" in exported_text
    # A fresh registry can be restored from the hash-only export.
    restored = tmp_path / "restored.json"
    rs.import_registry(exported, restored)
    assert rs.get_agent("one", restored)["tool_count"] == 1
    imported = rs.import_registry({"agents": {"two": {"tools": ["memory_get"], "token": "b" * 43}}}, restored)
    assert imported["total"] == 2
    assert rs.get_agent("two", restored)["tool_count"] == 1
