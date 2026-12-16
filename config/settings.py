from pathlib import Path
from typing import Dict, List, Optional, Union
import os
import stat
import yaml
from pydantic import model_validator, BaseModel, Field, field_validator


def _get_default_runtime_dir() -> str:
    return os.environ.get("XDG_RUNTIME_DIR", f"/run/user/{os.getuid()}" if hasattr(os, "getuid") else "/tmp")


class ServerConfig(BaseModel):
    business_socket: str = Field(default_factory=lambda: os.path.join(_get_default_runtime_dir(), "qdrant-bge.sock"))
    admin_socket: str = Field(default_factory=lambda: os.path.join(_get_default_runtime_dir(), "qdrant-bge-admin.sock"))
    socket_mode: int = 0o600
    max_request_bytes: int = 4 * 1024 * 1024  # 4MB
    drain_timeout_seconds: float = 5.0
    allowed_agents: List[str] = Field(
        default_factory=lambda: [
            "hermes",
            "openclaw",
            "opencode",
            "dsh",
            "qwenwork",
            "doubao",
            "zcode",
            "claude_code",
            "pi",
            "gemini_cli",
            "kle",
            "system",
            "default_agent",
            "test_runner",
        ]
    )
    # 显式拒绝清单：即使 agent 也出现在 allowed_agents 中，denied_agents 仍优先拒绝。
    denied_agents: List[str] = Field(default_factory=list)
    # 写侧集合选择拒绝清单（main.py 消费；默认仅 system 可带 collection_name 写入）
    create_collection_allowlist: List[str] = Field(default_factory=lambda: ["system"])


    @field_validator("socket_mode", mode="before")
    @classmethod
    def parse_socket_mode(cls, v: Union[int, str]) -> int:
        if isinstance(v, str):
            return int(v, 8) if v.startswith(("0o", "0O")) else int(v)
        return int(v)


class ModelConfig(BaseModel):
    name_or_path: str = "BAAI/bge-m3"
    device: str = "cpu"
    fp16: bool = True
    max_batch: int = 16
    max_queue_size: int = 64
    idle_timeout_seconds: int = 0
    max_token_length: int = 8192
    preload_on_start: bool = False
    load_timeout_seconds: float = 120.0
    request_load_wait_seconds: float = 25.0
    load_stall_exit_seconds: float = 180.0
    watchdog_exit_enabled: bool = False


class StorageConfig(BaseModel):
    sqlite_path: str = "data/sessions.db"
    busy_timeout: int = 5000
    wal_enabled: bool = True
    idempotency_retention_days: int = 7

    # 兼容 wal_mode 命名访问
    @property
    def wal_mode(self) -> bool:
        return self.wal_enabled

    @wal_mode.setter
    def wal_mode(self, value: bool) -> None:
        self.wal_enabled = value


# 保持向后兼容别名
DatabaseConfig = StorageConfig


class QdrantConfig(BaseModel):
    url: str = "http://localhost:6333"
    api_key: Optional[str] = ""
    timeout: float = 10.0
    prefer_grpc: bool = True
    collections: List[str] = Field(
        default_factory=lambda: ["ai_memory", "crypto_standards", "project_docs"]
    )

    @model_validator(mode="after")
    def validate_primary(self) -> "QdrantConfig":
        if self.collections and (not self.collections[0].strip() or
                                 self.collections[0] in {"crypto_standards", "project_docs"}):
            raise ValueError("primary collection must be a memory collection")
        return self


class SearchConfig(BaseModel):
    """检索语义契约配置（契约 v1，见 DOC-AMR-04-API「检索语义契约 v1」节）"""

    # 作用域 fallback：显式传 project_id 时收窄至 [传入值] ∪ fallback；治理链路 retrieve = 当前项目 ∪ fallback
    project_fallback_ids: List[str] = Field(default_factory=lambda: ["global", "general"])
    # 低分截断阈值（F2-2 用黄金集校准后填入；None 表示不设默认阈值）
    default_score_threshold: Optional[float] = None
    # ---- v2 检索契约键（2026-11-21，多模型共识终版方案；此前为 getattr 隐式键，Pydantic 会静默丢弃配置覆盖） ----
    # 读侧可检索集合白名单（daemon 强制；project_docs 与 all 展开语义一律拒绝）
    allowed_collections: List[str] = Field(default_factory=lambda: ["ai_memory", "crypto_standards"])
    # naive ISO 时间参数补全用的服务时区
    local_timezone: str = "Asia/Shanghai"
    # 集合级 filter profile：无 status 字段的集合（文档切块）不注入 ACTIVE 强制过滤
    collection_status_enforcement: Dict[str, bool] = Field(
        default_factory=lambda: {"ai_memory": True, "crypto_standards": False}
    )

    @model_validator(mode="after")
    def _v2_search_keys_guard(self) -> "SearchConfig":
        # ① 记忆主集合的 status 过滤不可关闭（否则默认检索会召回 DELETED/HISTORICAL）
        if self.collection_status_enforcement.get("ai_memory") is not True:
            raise ValueError("search.collection_status_enforcement['ai_memory'] must be true")
        # ② allowed_collections 必须是已知集合的子集
        _known = {"ai_memory", "crypto_standards", "project_docs"}
        bad = [c for c in self.allowed_collections if c not in _known]
        if bad:
            raise ValueError(f"search.allowed_collections contains unknown collections: {bad}")
        if "ai_memory" not in self.allowed_collections:
            raise ValueError("search.allowed_collections must include 'ai_memory'")
        return self


class DistillationConfig(BaseModel):
    """会话认知提纯配置 (RFC-004 & RFC-005)"""
    enable_external_model: bool = False
    base_url: str = "http://localhost:8000/v1"
    model: str = "gpt-4o"
    api_key: Optional[str] = ""
    timeout: float = 30.0
    max_retries: int = 3
    retry_delay: float = 1.0


class AppConfig(BaseModel):
    server: ServerConfig = Field(default_factory=ServerConfig)
    model: ModelConfig = Field(default_factory=ModelConfig)
    storage: StorageConfig = Field(default_factory=StorageConfig)
    qdrant: QdrantConfig = Field(default_factory=QdrantConfig)
    search: SearchConfig = Field(default_factory=SearchConfig)
    distillation: DistillationConfig = Field(default_factory=DistillationConfig)

    # 兼容 database 属性访问
    @property
    def database(self) -> StorageConfig:
        return self.storage

    @database.setter
    def database(self, value: StorageConfig) -> None:
        self.storage = value


def check_and_fix_file_permissions(config_path: Path) -> None:
    """保证 config.yaml 的权限严格为 0600，且其父目录不向 public 暴露"""
    if config_path.exists():
        current_mode = stat.S_IMODE(os.stat(config_path).st_mode)
        if current_mode != 0o600:
            os.chmod(config_path, 0o600)


def load_config(config_path: Optional[str | Path] = None) -> AppConfig:
    """
    加载配置文件。优先读取传入路径，其次 config/config.yaml，未找到时退回 config/config.example.yaml
    """
    root_dir = Path(__file__).resolve().parent.parent

    if config_path is not None:
        target_path = Path(config_path)
    else:
        env_path = os.getenv("AMR_CONFIG_PATH")
        if env_path:
            target_path = Path(env_path)
        else:
            local_yaml = root_dir / "config" / "config.yaml"
            example_yaml = root_dir / "config" / "config.example.yaml"
            target_path = local_yaml if local_yaml.exists() else example_yaml

    if not target_path.exists():
        return AppConfig()

    check_and_fix_file_permissions(target_path)

    with open(target_path, "r", encoding="utf-8") as f:
        data = yaml.safe_load(f) or {}

    # 如果 yaml 中存在旧的 database 键而无 storage 键，做平滑兼容映射
    if "database" in data and "storage" not in data:
        data["storage"] = data.pop("database")
        if isinstance(data["storage"], dict) and "wal_mode" in data["storage"] and "wal_enabled" not in data["storage"]:
            data["storage"]["wal_enabled"] = data["storage"].pop("wal_mode")

    return AppConfig(**data)


# 全局单例配置示例
settings = load_config()
