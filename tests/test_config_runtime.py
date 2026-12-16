"""Runtime config overrides and config view tests."""
from __future__ import annotations

from pathlib import Path

import pytest

from config.settings import AppConfig
from src.config_runtime import (
    config_view,
    load_config_with_overrides,
    save_overrides,
    validate_updates,
)


def test_merge_and_live_restart_classification(tmp_path: Path) -> None:
    cfg_file = tmp_path / "config.yaml"
    cfg_file.write_text("model:\n  device: cpu\n  max_batch: 16\nsearch:\n  default_score_threshold: 0.5\n")
    overrides = tmp_path / "runtime" / "overrides.json"
    cfg = load_config_with_overrides(cfg_file, overrides)
    normalized, restart = validate_updates(
        {"search.default_score_threshold": 0.6, "model.max_batch": 32}, cfg
    )
    assert normalized["search.default_score_threshold"] == 0.6
    assert restart == ["model.max_batch"]
    save_overrides(normalized, overrides)
    loaded = load_config_with_overrides(cfg_file, overrides)
    assert loaded.search.default_score_threshold == 0.6
    assert loaded.model.max_batch == 32


def test_read_only_and_invalid_values_rejected(tmp_path: Path) -> None:
    cfg = AppConfig()
    with pytest.raises(ValueError):
        validate_updates({"storage.sqlite_path": "/tmp/x"}, cfg)
    with pytest.raises(ValueError):
        validate_updates({"model.device": "tpu"}, cfg)
    with pytest.raises(ValueError):
        validate_updates({"search.local_timezone": "Not/AZone"}, cfg)


def test_config_view_masks_secret_and_marks_source(tmp_path: Path) -> None:
    cfg = AppConfig()
    overrides = tmp_path / "overrides.json"
    save_overrides({"search.default_score_threshold": 0.7}, overrides)
    view = config_view(cfg, overrides)
    fields = {item["key"]: item for item in view["fields"]}
    assert fields["search.default_score_threshold"]["source"] == "override"
    assert fields["qdrant.api_key"]["type"] == "secret"
    assert fields["qdrant.api_key"]["value"] is None


def test_saved_secret_never_visible_and_pending_clears_at_restart(tmp_path):
    overrides = tmp_path / "runtime" / "overrides.json"
    save_overrides({"qdrant.api_key": "private-sample"}, overrides)
    view = config_view(AppConfig(), overrides)
    assert "private-sample" not in str(view)
    assert view["restart_required"] == ["qdrant.api_key"]
    assert not config_view(load_config_with_overrides(tmp_path / 'base', overrides), overrides)["restart_required"]


def test_corrupt_overrides_not_silently_replaced(tmp_path):
    overrides = tmp_path/"overrides.json"
    overrides.write_text("{bad")
    with pytest.raises(ValueError):
        save_overrides({"model.max_batch": 4}, overrides)
    assert overrides.read_text() == "{bad"
