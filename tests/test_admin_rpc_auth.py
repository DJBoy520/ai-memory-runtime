"""denied_agents enforcement tests for the business IPC authorization path."""
import pytest

from config.settings import AppConfig, ServerConfig
from src.interfaces.ipc.auth import authorize_agent
from src.interfaces.ipc.errors import RpcAgentUnauthorized


def _config(allowed, denied):
    cfg = AppConfig()
    cfg.server.allowed_agents = list(allowed)
    cfg.server.denied_agents = list(denied)
    return cfg


def test_denied_agent_wins_even_when_allowed():
    cfg = _config(["dsh", "system"], ["dsh"])
    with pytest.raises(RpcAgentUnauthorized, match="explicitly denied") as exc:
        authorize_agent(cfg, {"agent_id": "dsh"})
    assert exc.value.code == -32001
    assert exc.value.data == {"agent_id": "dsh"}
    assert "AGENT_UNAUTHORIZED" in str(exc.value)


def test_denied_agent_is_case_insensitive_and_trimmed():
    cfg = _config(["dsh", "system"], ["  DSH  "])
    with pytest.raises(RpcAgentUnauthorized):
        authorize_agent(cfg, {"agent_id": "DSH"})
    with pytest.raises(RpcAgentUnauthorized):
        authorize_agent(cfg, {"agent_id": "dsh"})


def test_denied_agent_not_in_allowed_still_denied():
    cfg = _config(["system"], ["zcode"])
    with pytest.raises(RpcAgentUnauthorized, match="explicitly denied"):
        authorize_agent(cfg, {"agent_id": "zcode"})


def test_allowed_agents_unaffected_without_deny_entry():
    cfg = _config(["dsh", "system"], [])
    agent_id, instance_id = authorize_agent(
        cfg, {"agent_id": "DSH", "instance_id": " i-1 "}
    )
    assert agent_id == "dsh"
    assert instance_id == "i-1"

    system_id, _ = authorize_agent(cfg, {})
    assert system_id == "system"


def test_denied_agents_defaults_and_validation():
    server = ServerConfig()
    assert server.denied_agents == []
    cfg = AppConfig(server={"allowed_agents": ["a"], "denied_agents": ["b"]})
    assert cfg.server.denied_agents == ["b"]
    with pytest.raises(RpcAgentUnauthorized):
        authorize_agent(cfg, {"agent_id": "b"})
