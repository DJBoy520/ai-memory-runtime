"""Editable runtime configuration with a separate, validated overrides file.

The daemon keeps its deployment ``config.yaml`` (which may contain secrets)
read-only.  Only explicitly whitelisted fields can be changed through the admin
console/CLI; changes are persisted in ``config/runtime/overrides.json`` and
merged at startup.  Live fields are also applied to the running process.
"""
from __future__ import annotations

import copy
import fcntl
from contextlib import contextmanager
import json
import math
import os
import tempfile
import time
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Tuple
from zoneinfo import ZoneInfo

from config.settings import AppConfig, load_config

__all__ = [
    "CONFIG_FIELDS",
    "LIVE_KEYS",
    "apply_runtime_updates",
    "config_view",
    "load_config_with_overrides",
    "read_overrides",
    "save_overrides",
    "set_config_value",
    "update_runtime_config",
    "validate_updates",
]

DEFAULT_OVERRIDES_PATH = os.environ.get(
    "AMR_CONFIG_OVERRIDES_FILE", "config/runtime/overrides.json"
)

# type: string | bool | int | float | list | secret | readonly
CONFIG_FIELDS: List[Dict[str, Any]] = [
    # ---- read-only identity / deployment ----
    {"key": "model.name_or_path", "section": "模型", "label": "模型路径", "type": "readonly"},
    {"key": "storage.sqlite_path", "section": "存储", "label": "SQLite 路径", "type": "readonly"},
    {"key": "server.business_socket", "section": "服务", "label": "业务 Socket", "type": "readonly"},
    {"key": "server.admin_socket", "section": "服务", "label": "管理 Socket", "type": "readonly"},
    {"key": "qdrant.url", "section": "Qdrant", "label": "服务地址", "type": "readonly"},
    {"key": "qdrant.collections", "section": "Qdrant", "label": "集合", "type": "readonly"},
    {"key": "search.allowed_collections", "section": "检索", "label": "可检索集合", "type": "readonly"},
    {"key": "server.allowed_agents", "section": "Agent", "label": "兼容白名单", "type": "readonly",
     "help": "仅作为注册表缺失时的兜底；实际准入请使用 Agent 访问页面。"},
    {"key": "server.denied_agents", "section": "Agent", "label": "兼容拒绝名单", "type": "readonly"},

    # ---- model ----
    {"key": "model.device", "section": "模型", "label": "运行设备", "type": "select",
     "options": ["cpu", "cuda", "cuda:0"], "apply": "restart",
     "help": "切换设备后需要重启 daemon 并重新加载模型。"},
    {"key": "model.fp16", "section": "模型", "label": "FP16", "type": "bool", "apply": "restart",
     "help": "仅 CUDA 生效；CPU 始终使用 FP32。"},
    {"key": "model.preload_on_start", "section": "模型", "label": "启动预加载", "type": "bool", "apply": "restart"},
    {"key": "model.idle_timeout_seconds", "section": "模型", "label": "空闲卸载（秒）", "type": "int",
     "min": 0, "max": 86400, "apply": "live", "help": "0 表示模型常驻。"},
    {"key": "model.max_batch", "section": "模型", "label": "最大 batch", "type": "int",
     "min": 1, "max": 256, "apply": "live"},
    {"key": "model.max_queue_size", "section": "模型", "label": "最大队列", "type": "int",
     "min": 1, "max": 4096, "apply": "live"},
    {"key": "model.max_token_length", "section": "模型", "label": "最大 token 长度", "type": "int",
     "min": 128, "max": 8192, "apply": "restart"},

    # ---- server ----
    {"key": "server.max_request_bytes", "section": "服务", "label": "最大请求体（字节）", "type": "int",
     "min": 65536, "max": 67108864, "apply": "live"},
    {"key": "server.drain_timeout_seconds", "section": "服务", "label": "排空超时（秒）", "type": "float",
     "min": 0, "max": 60, "apply": "live"},

    # ---- storage ----
    {"key": "storage.busy_timeout", "section": "存储", "label": "SQLite busy timeout（ms）", "type": "int",
     "min": 100, "max": 60000, "apply": "live"},
    {"key": "storage.idempotency_retention_days", "section": "存储", "label": "幂等键保留天数", "type": "int",
     "min": 1, "max": 365, "apply": "live"},

    # ---- qdrant ----
    {"key": "qdrant.timeout", "section": "Qdrant", "label": "请求超时（秒）", "type": "float",
     "min": 1, "max": 120, "apply": "live"},
    {"key": "qdrant.prefer_grpc", "section": "Qdrant", "label": "优先 gRPC", "type": "bool", "apply": "live"},
    {"key": "qdrant.api_key", "section": "Qdrant", "label": "API Key", "type": "secret", "apply": "restart",
     "help": "留空表示不修改；输入新值后保存，重启 daemon 生效。"},

    # ---- search ----
    {"key": "search.default_score_threshold", "section": "检索", "label": "默认分数阈值", "type": "float",
     "min": 0, "max": 1, "nullable": True, "apply": "live", "help": "留空表示不设置默认阈值。"},
    {"key": "search.project_fallback_ids", "section": "检索", "label": "项目 fallback", "type": "list",
     "apply": "live", "help": "每行一个项目 ID，例如 global / general。"},
    {"key": "search.local_timezone", "section": "检索", "label": "本地时区", "type": "string", "apply": "live",
     "help": "例如 Asia/Shanghai；用于补全不带时区的时间参数。"},

    # ---- distillation ----
    {"key": "distillation.enable_external_model", "section": "外部提炼", "label": "启用外部模型", "type": "bool",
     "apply": "restart", "risky": True, "help": "启用后会话内容会发送到配置的外部模型端点。"},
    {"key": "distillation.base_url", "section": "外部提炼", "label": "端点 URL", "type": "string", "apply": "restart"},
    {"key": "distillation.model", "section": "外部提炼", "label": "模型名", "type": "string", "apply": "restart"},
    {"key": "distillation.timeout", "section": "外部提炼", "label": "超时（秒）", "type": "float",
     "min": 1, "max": 600, "apply": "restart"},
    {"key": "distillation.max_retries", "section": "外部提炼", "label": "最大重试", "type": "int",
     "min": 0, "max": 20, "apply": "restart"},
    {"key": "distillation.api_key", "section": "外部提炼", "label": "API Key", "type": "secret", "apply": "restart",
     "help": "留空表示不修改。"},
]

FIELD_MAP: Dict[str, Dict[str, Any]] = {field["key"]: field for field in CONFIG_FIELDS}
LIVE_KEYS = frozenset(key for key, field in FIELD_MAP.items() if field.get("apply") == "live")
SECRET_KEYS = frozenset(key for key, field in FIELD_MAP.items() if field["type"] == "secret")


# ---------------------------------------------------------------------------
# dotted path helpers
# ---------------------------------------------------------------------------
def _get(config: Any, dotted: str) -> Any:
    value = config
    for part in dotted.split("."):
        if isinstance(value, Mapping):
            value = value.get(part)
        else:
            value = getattr(value, part, None)
    return value


def _set(config: Any, dotted: str, value: Any) -> None:
    parts = dotted.split(".")
    target = config
    for part in parts[:-1]:
        if isinstance(target, dict):
            target = target.setdefault(part, {})
        else:
            target = getattr(target, part)
    last = parts[-1]
    if isinstance(target, dict):
        target[last] = value
    else:
        setattr(target, last, value)


def set_config_value(config: Any, dotted: str, value: Any) -> None:
    """Public setter used by the admin update path."""
    _set(config, dotted, value)


def _deep_merge(base: Dict[str, Any], extra: Mapping[str, Any]) -> Dict[str, Any]:
    result = copy.deepcopy(base)
    for key, value in extra.items():
        if isinstance(value, Mapping) and isinstance(result.get(key), Mapping):
            result[key] = _deep_merge(dict(result[key]), value)
        else:
            result[key] = copy.deepcopy(value)
    return result


def _path(path: Optional[str | os.PathLike] = None) -> Path:
    return Path(path or os.environ.get("AMR_CONFIG_OVERRIDES_FILE") or DEFAULT_OVERRIDES_PATH)


def read_overrides(path: Optional[str | os.PathLike] = None) -> Dict[str, Any]:
    target = _path(path)
    try:
        data = json.loads(target.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    except (ValueError, OSError):
        raise ValueError("Cannot read runtime overrides. Repair the file before saving.") from None
    if not isinstance(data, dict) or type(data.get("_version", 1)) is not int:
        raise ValueError("Invalid runtime overrides")
    for key, value in data.items():
        if key != "_version" and not isinstance(value, dict):
            raise ValueError("Invalid runtime overrides section")
    return data


@contextmanager
def _writer(target):
    target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with target.with_suffix(target.suffix + ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def _atomic_write_json(path: Path, data: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(path.parent, 0o700)
    except OSError:
        pass
    fd, tmp = tempfile.mkstemp(prefix=".overrides-", dir=str(path.parent))
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(data, handle, ensure_ascii=False, indent=2, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def load_config_with_overrides(
    config_path: Optional[str | os.PathLike] = None,
    overrides_path: Optional[str | os.PathLike] = None,
) -> AppConfig:
    base = load_config(config_path)
    overrides = read_overrides(overrides_path)
    if not overrides:
        return base
    merged = _deep_merge(base.model_dump(), overrides)
    return AppConfig.model_validate(merged)


def _coerce(field: Mapping[str, Any], raw: Any) -> Any:
    kind = field["type"]
    if kind == "bool":
        if type(raw) is not bool:
            raise ValueError("must be boolean")
        return raw
    if kind == "int":
        if isinstance(raw, bool) or not isinstance(raw, int):
            raise ValueError("must be an integer")
        if "min" in field and raw < field["min"]:
            raise ValueError(f"must be >= {field['min']}")
        if "max" in field and raw > field["max"]:
            raise ValueError(f"must be <= {field['max']}")
        return raw
    if kind == "float":
        if isinstance(raw, bool) or not isinstance(raw, (int, float)):
            raise ValueError("must be a number")
        value = float(raw)
        if not math.isfinite(value):
            raise ValueError("must be finite")
        if "min" in field and value < field["min"]:
            raise ValueError(f"must be >= {field['min']}")
        if "max" in field and value > field["max"]:
            raise ValueError(f"must be <= {field['max']}")
        return value
    if kind == "list":
        if isinstance(raw, str):
            raw = [item.strip() for item in raw.split(",") if item.strip()]
        if not isinstance(raw, list) or any(not isinstance(item, str) or not item.strip() for item in raw):
            raise ValueError("must be a list of non-empty strings")
        return [item.strip() for item in raw]
    if kind == "string":
        if not isinstance(raw, str) or not raw.strip():
            raise ValueError("must be a non-empty string")
        if field["key"] == "search.local_timezone":
            try:
                ZoneInfo(raw.strip())
            except Exception as exc:
                raise ValueError("unknown timezone") from exc
        return raw.strip()
    if kind == "secret":
        if not isinstance(raw, str) or not raw:
            raise ValueError("must be a non-empty string")
        return raw
    if kind == "select":
        if not isinstance(raw, str) or raw not in field.get("options", []):
            raise ValueError("unsupported value")
        return raw
    raise ValueError("unsupported field type")


def validate_updates(
    updates: Mapping[str, Any],
    config: AppConfig,
) -> Tuple[Dict[str, Any], List[str]]:
    if not isinstance(updates, Mapping) or not updates:
        raise ValueError("updates must be a non-empty object")
    normalized: Dict[str, Any] = {}
    restart_keys: List[str] = []
    for key, raw in updates.items():
        field = FIELD_MAP.get(key)
        if field is None:
            raise ValueError(f"unknown config key: {key}")
        if field["type"] == "readonly":
            raise ValueError(f"config key is read-only: {key}")
        if key in SECRET_KEYS and raw == "":
            continue
        if key == "search.default_score_threshold" and raw is None:
            normalized[key] = None
        elif key == "search.default_score_threshold" and raw == "":
            normalized[key] = None
        else:
            normalized[key] = _coerce(field, raw)
        if field.get("apply") == "restart":
            restart_keys.append(key)
    if not normalized:
        raise ValueError("no changes supplied")
    # Validate the whole snapshot before touching disk.
    snapshot = config.model_dump()
    for key, value in normalized.items():
        parts = key.split(".")
        node = snapshot
        for part in parts[:-1]:
            node = node.setdefault(part, {})
        node[parts[-1]] = value
    AppConfig.model_validate(snapshot)
    return normalized, restart_keys


def save_overrides(
    updates: Mapping[str, Any],
    path: Optional[str | os.PathLike] = None,
) -> Dict[str, Any]:
    target = _path(path)
    with _writer(target):
        return _commit(target, read_overrides(target), updates)


def _commit(target, current, updates):
    merged = copy.deepcopy(current)
    for key, value in updates.items():
        _set(merged, key, value)
    merged["_version"] = current.get("_version", 1) + 1
    _atomic_write_json(target, merged)
    return merged


def update_runtime_config(app, updates, expected_version=None):
    """Serialize the complete read/validate/save/apply operation for Web and CLI."""
    target = _path(app.config_overrides_path)
    with _writer(target):
        current = read_overrides(target)
        if expected_version is not None and (
            type(expected_version) is not int or expected_version != current.get("_version", 1)
        ):
            raise ValueError("Configuration version changed. Refresh before saving.")
        saved = AppConfig.model_validate(_deep_merge(app.config.model_dump(), current))
        normalized, _ = validate_updates(updates, saved)
        candidate = None
        if normalized.keys() & {"qdrant.timeout", "qdrant.prefer_grpc"}:
            timeout = normalized.get("qdrant.timeout", app.config.qdrant.timeout)
            grpc = normalized.get("qdrant.prefer_grpc", app.config.qdrant.prefer_grpc)
            candidate = app.qdrant_manager.prepare_transport(timeout, grpc)
        try:
            previous = {k: _get(app.config, k) for k in normalized if k in LIVE_KEYS}
            _commit(target, current, normalized)
            try:
                apply_runtime_updates(app, normalized)
            except Exception:
                _atomic_write_json(target, current)
                apply_runtime_updates(app, previous)
                raise
            if candidate is not None:
                app.qdrant_manager.install_transport(candidate, timeout, grpc)
                candidate = None
        finally:
            if candidate is not None:
                app.qdrant_manager.dispose(candidate)
        view = config_view(app.config, target)
        return {"updated": sorted(normalized), "restart_required": view["restart_required"], "config": view}


def apply_runtime_updates(app: Any, updates: Mapping[str, Any]) -> List[str]:
    """Apply live-safe values; return keys that still require a restart."""
    restart: List[str] = []
    for key, value in updates.items():
        field = FIELD_MAP.get(key)
        if field is None:
            continue
        if field.get("apply") == "restart":
            restart.append(key)
            continue
        if key == "storage.busy_timeout":
            app.session_store.set_busy_timeout(value)
        elif key.startswith("server."):
            attr = "max_request_bytes" if key == "server.max_request_bytes" else "drain_timeout"
            for server in (app.server.business_server, app.server.admin_server):
                setattr(server, attr, value)
        elif key == "model.idle_timeout_seconds":
            app.engine.set_idle_timeout(value)
        elif key in ("model.max_queue_size", "model.max_batch"):
            setattr(app.engine, key.split(".")[1], value)
        # Service and worker normally share app.config. Injected instances may own copies.
        _set(app.config, key, value)
        for owner in ("memory_service", "outbox_worker"):
            cfg = getattr(getattr(app, owner, None), "config", None)
            if cfg is not None and cfg is not app.config:
                _set(cfg, key, value)
    return restart


def _display_value(field: Mapping[str, Any], config: AppConfig) -> Any:
    if field["type"] == "secret":
        return None
    value = _get(config, field["key"])
    if field["type"] == "list" and not isinstance(value, list):
        return []
    return value


def config_view(
    config: AppConfig,
    overrides_path: Optional[str | os.PathLike] = None,
) -> Dict[str, Any]:
    overrides = read_overrides(overrides_path)
    saved = AppConfig.model_validate(_deep_merge(config.model_dump(), overrides))
    pending = []
    fields: List[Dict[str, Any]] = []
    for field in CONFIG_FIELDS:
        item = dict(field)
        item["value"] = _display_value(field, saved)
        item["effective"] = _display_value(field, config)
        item["pending"] = _get(saved, field["key"]) != _get(config, field["key"])
        if item["pending"] and field.get("apply") == "restart":
            pending.append(field["key"])
        item["configured"] = bool(_get(saved, field["key"])) if field["type"] == "secret" else None
        parts = field["key"].split(".")
        node: Any = overrides
        source = "config"
        try:
            for part in parts:
                if not isinstance(node, Mapping) or part not in node:
                    raise KeyError
                node = node[part]
            source = "override"
        except KeyError:
            source = "config"
        item["source"] = source
        item["editable"] = field["type"] != "readonly"
        fields.append(item)
    return {
        "version": overrides.get("_version", 1),
        "restart_required": sorted(pending),
        "overrides_path": str(_path(overrides_path)),
        "fields": fields,
        "sections": list(dict.fromkeys(field["section"] for field in CONFIG_FIELDS)),
        "generated_at": int(time.time()),
    }
