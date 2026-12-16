"""Admin API tests for agent registry and structured config endpoints."""
from __future__ import annotations

import os
from pathlib import Path

from fastapi.testclient import TestClient

from tests.admin_web_test_utils import csrf_headers, login, make_app


def test_agent_crud_and_token_visibility(tmp_path: Path, monkeypatch) -> None:
    registry = tmp_path / "agents" / "registry.json"
    monkeypatch.setenv("AMR_AGENT_REGISTRY_FILE", str(registry))
    app, fake, _ = make_app(tmp_path)
    client = TestClient(app)
    csrf = login(client)

    created = client.post(
        "/api/agents",
        headers=csrf_headers(csrf),
        json={"agent_id": "new_agent", "tools": ["memory_search", "memory_get"], "enabled": True},
    )
    assert created.status_code == 200, created.text
    assert created.json()["audit_recorded"] is True
    token = created.json()["token"]
    assert token and len(token) >= 32

    listed = client.get("/api/agents")
    assert listed.status_code == 200
    body = listed.json()
    assert body["agents"][0]["agent_id"] == "new_agent"
    assert token not in listed.text
    assert "token_hash" not in listed.text
    assert body["templates"] and body["tool_catalog"]

    patched = client.patch(
        "/api/agents/new_agent",
        headers=csrf_headers(csrf),
        json={"enabled": False, "display_name": "New Agent", "token": "r" * 43},
    )
    assert patched.status_code == 200
    assert patched.json()["agent"]["enabled"] is False
    assert patched.json()["agent"]["token_hint"] == "rrrr"

    rotated = client.post("/api/agents/new_agent/rotate", headers=csrf_headers(csrf))
    assert rotated.status_code == 200
    assert rotated.json()["token"] != token

    deleted = client.delete("/api/agents/new_agent", headers=csrf_headers(csrf))
    assert deleted.status_code == 200
    assert client.get("/api/agents").json()["agents"] == []
    assert any(call[0] == "record_audit" for call in fake.calls)


def test_agent_import_export_and_invalid_create(tmp_path: Path, monkeypatch) -> None:
    registry = tmp_path / "agents" / "registry.json"
    monkeypatch.setenv("AMR_AGENT_REGISTRY_FILE", str(registry))
    app, _, _ = make_app(tmp_path)
    client = TestClient(app)
    csrf = login(client)

    bad = client.post(
        "/api/agents",
        headers=csrf_headers(csrf),
        json={"agent_id": "Bad ID", "tools": ["memory_search"]},
    )
    assert bad.status_code == 400

    imported = client.post(
        "/api/agents/import",
        headers=csrf_headers(csrf),
        json={"agents": {"imported": {"tools": ["memory_search"], "token": "z" * 43}}},
    )
    assert imported.status_code == 200, imported.text
    exported = client.get("/api/agents/export")
    assert exported.status_code == 200
    assert "token_hash" in exported.text
    assert "zzzz" in exported.text
    assert "imported" in exported.text


def test_config_endpoints(tmp_path: Path) -> None:
    app, fake, _ = make_app(tmp_path)
    client = TestClient(app)
    csrf = login(client)
    got = client.get("/api/config")
    assert got.status_code == 200
    assert got.json()["fields"][0]["key"] == "model.device"
    updated = client.patch(
        "/api/config",
        headers=csrf_headers(csrf),
        json={"updates": {"model.device": "cpu"}},
    )
    assert updated.status_code == 200
    assert updated.json()["updated"] == ["model.device"]
    assert any(call[0] == "update_config" for call in fake.calls)


def test_registry_commit_survives_audit_failure(tmp_path, monkeypatch):
    monkeypatch.setenv("AMR_AGENT_REGISTRY_FILE", str(tmp_path / "registry.json"))
    app, fake, _ = make_app(tmp_path)
    client = TestClient(app)
    csrf = login(client)

    def unavailable(**params):
        raise TimeoutError("offline")

    monkeypatch.setattr(fake, "record_audit", unavailable)
    created = client.post("/api/agents", headers=csrf_headers(csrf),
                          json={"agent_id": "isolated", "tools": ["memory_search"]})
    assert created.status_code == 200 and created.json()["token"]
    assert created.json()["audit_recorded"] is False
    assert client.get("/api/agents").json()["agents"][0]["agent_id"] == "isolated"
