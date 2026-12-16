# 独立审计（跨厂商）：AMR 2.4 配置热加载 — GLM-5.3-Flash

- 日期：2026-12-16
- 审计者：GLM-5.3-Flash（智谱），经 `agents-anywhere` provider（`https://tokens-anywhere.cn/v1`）调用
- 执行方式：Codex `exec -s read-only`，只读代码审计，不修改文件
- 被审计版本：`c6d5698`（`main` = `release/2.x`）
- 范围：`src/config_runtime.py`、`src/main.py`（`admin.config.update`）、`config/settings.py`、`src/core/engine.py`、`src/core/qdrant.py`、`src/interfaces/ipc/server.py`、`src/core/session_store.py`、`src/service/memory_service.py`、`src/cognitive/`、`scripts/amr_distill_runner.py`、`web/src/pages/settings/ConfigPanel.tsx`
- 独立性：与上一份 DeepSeek 审计不同厂商；模型经第三方聚合服务 agents-anywhere 提供，不是智谱官方直连，也不构成安全审计。

## 模型来源

- 原 Magpie `agents-anywhere` provider 只启用了 MiniMax-M3/M3.1-Flash/M4、deepseek-flash、kimi-k3.1-pro。
- 查询该 provider 的 `/v1/models`，发现目录中还有 `glm-5.3-flash`；用现有 provider key 验证 OpenAI Responses API 可用。
- 本次未修改 Magpie/DSH 共享配置，仅为审计在本机 Codex 增加了一个指向该 provider 的 profile（模型 `glm-5.3-flash`，0600，含 token，不入库）。

## 结论：字段分类

- 真正 live：`search.default_score_threshold`、`search.project_fallback_ids`、`search.local_timezone`；`model.idle_timeout_seconds` 只改了属性，已有 Timer 不重排。
- **误标 restart、实际已即时生效**：`storage.idempotency_retention_days`。`MemoryService` 和 `OutboxWorker` 持有同一个 `AppConfig`，每次清理直接读取新值，因此下一次清理就会使用新值，尽管字段标为 `restart`。
- 需重启：模型参数、server 参数、Qdrant 参数、SQLite `busy_timeout` 等确实由组件初始化时复制。
- 只读字段分类正确。
- **严重不一致**：`main.py:738-745` 对所有 restart 字段先执行 `set_config_value(self.config, ...)`，导致 UI/`config_view` 显示新值，但 `QdrantManager`、`SessionStore`、`UDSServer`、`BGEM3Engine` 仍是旧值。

## 发现的问题

### P0-1：effective / pending 不一致

- 位置：`src/main.py:738-745`、`src/config_runtime.py:306-328`
- 证据：`admin.config.update` 先把所有规范化后的键写入运行时 `self.config`，再调用 `apply_runtime_updates()`；后者对 `apply == "restart"` 的键直接跳过。`config_view()` 读取的就是被改写的运行时模型。
- 影响：`admin.config.get` / UI 无法区分已生效值与待重启值；组件仍是旧值。`storage.idempotency_retention_days` 更是已经提前生效。
- 修复：restart 字段只落盘；`config_view` 返回 `effective`、`pending`、`source`；UI 显示“待重启”。

### P0-2：空闲定时器不重排

- 位置：`src/config_runtime.py:321-325`、`src/core/engine.py:376-404`
- 证据：热更新只改 `engine.idle_timeout_seconds`。已启动的 `threading.Timer` 不会取消或重排；回调也不重新检查当前 `idle_timeout_seconds`；模型处于 READY 且无定时器时也不会补排。
- 影响：旧超时仍触发卸载；改成 0 后仍可能卸载模型，违反“0 表示常驻”；改成更大/更小值均不生效。
- 修复：在状态锁/队列锁内取消并按当前状态重排；回调执行前复核 `idle_timeout_seconds`。

### P1-1：overrides 并发丢失更新

- 位置：`src/config_runtime.py:289-303`（另见 `159-167`）
- 证据：`save_overrides` 是无锁 read-modify-write；`admin.config.update` 的 validate→save→apply 也没有进程内或跨进程串行化。
- 影响：Web/CLI 或两个并发 RPC 同时保存时，后写会覆盖先写字段；内存更新顺序还可能与文件顺序不一致。
- 修复：flock/进程内锁、文件版本号与 CAS；对 `admin.config.update` 整体串行化。

### P1-2：损坏 overrides 静默回退

- 位置：`src/config_runtime.py:159-167`
- 证据：读取异常或 JSON 非 dict 时直接返回 `{}`。`load_config_with_overrides` 随即使用基础配置；下一次 `save_overrides` 会把损坏文件覆盖成只含本次更新的内容。
- 影响：配置静默回滚，管理员不易发现；历史 overrides 可能永久丢失。
- 修复：启动和 `config.get` 显式报错；保留 last-known-good；禁止在损坏文件上盲写。

### P1-3：distillation.* override 对 runner 完全不生效

- 位置：`scripts/amr_distill_runner.py:264-268`；消费方 `src/cognitive/distill_runner.py:65-70`
- 证据：runner 只调用 `load_config()`（只读 `config.yaml` / `AMR_CONFIG_PATH`），不加载 `config/runtime/overrides.json`。systemd timer 实际执行的就是该脚本。
- 影响：即使 daemon 重启，独立 runner 也读不到 `distillation.*` override；外部模型开关、端点、密钥、重试配置无法按 UI 保存值运行。
- 修复：runner 使用 `load_config_with_overrides()`，统一 `AMR_CONFIG_OVERRIDES_FILE` 与优先级（CLI > env > config）。

### P1-4：live 更新无组件级 apply / rollback，审计为 best-effort

- 位置：`src/main.py:732-750`、`src/main.py:172-188`
- 证据：先落盘再散点赋值，没有 per-component `validate/apply/health/rollback`；`_record_admin_audit` 捕获所有异常，配置写成功但审计记录失败时只打 warning。
- 影响：部分成功时难以给出准确状态；配置已变更却可能没有治理记录。
- 修复：引入 `ReloadableComponent.validate/apply/rollback`，先 dry-run 再按依赖顺序应用；配置审计应至少返回 warning 或写入可靠审计通道。

### P2：其他风险

- **Qdrant 生命周期**：`src/core/qdrant.py:50-99` 在初始化时复制 URL/API key/timeout/gRPC；启动后不会重建客户端。当前标 restart 正确，但缺少健康检查式重建协议。
- **配置版本与审计弱**：`config_view` 固定 `version=1`，只有 `generated_at`；审计只记录 keys，不记录 old/new 值（敏感值除外）。
- **UI pending 不持久**：`web/src/pages/settings/ConfigPanel.tsx:455-482` 保存后短暂显示 `restartRequired`，刷新后只能靠 apply 标签和 override 来源判断，无法明确“待重启”。
- **外部 URL 校验弱**：`distillation.base_url` 只要求非空字符串，未校验 scheme/host；启用外部模型时可影响会话内容外发路径。
- **密钥落盘**：overrides 使用 `0600`、父目录 `0700`，权限处理正确；但密钥仍是明文 JSON，备份和运维文档必须明确“overrides 是敏感文件”。

## 执行者补充核对（非 GLM 原始发现）

- **配置读取入口分裂**：仓库中只有 `src/main.py:218` 使用 `load_config_with_overrides()`；`src/interfaces/mcp/bridge.py:46,270,352`、`src/core/session_store.py:444`、`src/core/qdrant.py:69`、`scripts/amr_distill_runner.py:264` 等仍调用 `load_config()`。daemon 重启后读取 overrides，但 MCP bridge（读取 `server.max_request_bytes`）、独立 runner（读取 `distillation.*`）等进程仍读 `config.yaml`，会出现跨进程配置不一致。后续任何热加载都必须先统一读取入口。
- **本机 systemd 部署的 overrides 不可写**：`systemd/amr.service` 使用 `ProtectSystem=strict`，`ReadWritePaths` 只包含 `/run/user/%U` 和 `data`；默认 overrides 路径 `config/runtime/overrides.json` 位于只读挂载。Unraid Docker 已挂载 `./config/runtime:/etc/amr/runtime` 且设置了 `AMR_CONFIG_OVERRIDES_FILE`，不受影响；但本机 Ubuntu 服务升级到 2.4 后保存配置会失败。需把 `config/runtime` 加入 `ReadWritePaths` 或显式设置 `AMR_CONFIG_OVERRIDES_FILE`。

## 分类结论与优先修复

分类不完全正确：`storage.idempotency_retention_days` 实际是 live（应明确为“下一次清理生效”）；`distillation.*` 即使标 restart 也不足以生效。其余 restart/只读分类基本符合当前组件生命周期。

优先修复：

1. 分离 effective/pending，restart 字段不写运行时 `self.config`。
2. 修复 idle Timer 取消/重排。
3. overrides 加锁、版本号、损坏显式失败和 last-known-good。
4. 统一配置读取入口（先修 distill runner，再处理 MCP bridge 等其他进程）。
5. 建立组件级 `validate/apply/rollback`，从 search、idle timeout、retention 开始。

## 与上一份审计的关系

- 一致：重启键写入运行时 config（P0）、idle timer 不重排（P0）、overrides 无锁（P1）、损坏静默回退（P1）、secret 明文落盘（P1/P2）、散点 `setattr`（P2）。
- GLM 新增：`storage.idempotency_retention_days` 实际已 live 的分类修正；distillation runner 完全不加载 overrides（P1）；配置审计 best-effort；UI pending 状态不持久；`distillation.base_url` 校验弱。
- 上一份“distillation 读取点不统一”的判断得到确认，并具体化为 runner 只调用 `load_config()`。

## 边界

这是跨厂商（GLM）的只读代码审计，但模型经第三方聚合服务 agents-anywhere 提供，不是智谱官方直连；审计过程未修改仓库，未做动态利用验证，也不能替代安全审计。修复后应补充针对并发、损坏文件、runner override 与 idle timer 的自动化测试。
