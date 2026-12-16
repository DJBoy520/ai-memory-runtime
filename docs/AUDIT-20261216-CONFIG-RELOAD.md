# 独立审计：AMR 2.4 配置热加载

> 后续补充：GLM-5.3-Flash 跨厂商审计见 [AUDIT-20261216-CONFIG-RELOAD-GLM](AUDIT-20261216-CONFIG-RELOAD-GLM.md)。

- 日期：2026-12-16
- 审计者：Codex `deepseek-v4-pro`，provider `sub2api_deepseek`（同厂商、不同路由）
- 方式：只读代码审计，不修改文件、不运行写命令
- 范围：`src/config_runtime.py`、`src/main.py` 的 `admin.config.update`、`config/settings.py`、`src/core/engine.py`、`src/core/qdrant.py`、`src/interfaces/ipc/server.py`、`src/core/session_store.py`、`src/service/memory_service.py`、`src/cognitive/`、`scripts/amr_distill_runner.py`

## 审计结论

### 当前真正 live 的项

- `model.idle_timeout_seconds`：写 `app.config.model` 与 `engine.idle_timeout_seconds`（`src/config_runtime.py` / `src/core/engine.py`）。
- `search.default_score_threshold`、`search.project_fallback_ids`、`search.local_timezone`：写 `app.config.search` 与 `memory_service.config.search`。

### 当前必须重启的项

- 模型 device/fp16/preload/max_batch/max_queue/max_token_length：Engine 初始化时固化。
- 服务 max_request_bytes/drain_timeout：`UDSServer` 构造时固化。
- 存储 busy_timeout/idempotency_retention_days：`SessionStore` 构造/连接时固化。
- Qdrant url/collections/timeout/prefer_grpc/api_key：`QdrantManager` 单例初始化时固化。
- distillation 全部：认知/提纯链路的读取点不统一。

### 发现的问题

1. **重启键写入运行时 config，但组件未重建**（P0）：`admin.config.update` 修改 `self.config`，UI 看到新值；Qdrant/SQLite/监听器仍是旧值。需要 effective/pending 分离。
2. **idle timer 不重排**（P0）：只改属性，已启动的 `threading.Timer` 仍按旧间隔触发。
3. **overrides 无并发锁**（P1）：read-modify-write 可能丢失更新。
4. **损坏静默回退**（P1）：`read_overrides` 捕获异常返回 `{}`，不告警。
5. **secret 明文落盘**（P1，0600）：overrides 含 Qdrant/外部模型 API Key；需在 UI/备份中明确。
6. **散点 setattr**（P2）：live 应用没有组件协议，后续字段扩展容易漏。
7. **缓存失效未验证**（P2）：时区、阈值等读取方需确认每次读取或显式失效。

## 建议

- **P0**：重启键只落盘；`config_view` 返回 `effective` 与 `pending`；UI 明确“待重启”，不要展示为已生效。
- **P0/P1**：修 idle timer；为 Qdrant/SessionStore/UDSServer 增加 `reconfigure()`，优先 `busy_timeout`、`max_request_bytes`、`drain_timeout`、`qdrant.timeout/prefer_grpc`。
- **P1**：overrides flock/版本号；损坏显式报错并保留 last-known-good。
- **P2**：ConfigManager + `ReloadableComponent`（validate/apply/health/rollback），依赖顺序 storage→qdrant→engine→server，代际排空与审计。
- **保留 restart**：模型 device/fp16/max_token_length、server socket、sqlite path/WAL、Qdrant URL/API key/collections。

## 边界

这是同厂商不同 provider 的第二意见，不是官方 DeepSeek 审计，也不能替代跨厂商/安全审计。Claude Code 的 Gemini 路由返回 `unrecognized_model`，Codex `gpt-6.1-terra` 返回 ChatGPT 账号不支持；后续已通过 agents-anywhere 的 GLM-5.3-Flash 补做跨厂商审计（见上方链接）。
