# Changelog

## 2.5.0 — 2026-12-16

- 主集合的单 ID 查询和时间浏览直读 SQLite，支持按创建时间和记忆 ID 稳定分页。语义检索批量验证版本、投影修订、正文和可见性。独立标准库继续按分块检索。
- 升级时自动添加时间索引。只有向量而无 SQLite 记录的个人记忆不再返回，旧投影缺少修订号时仍校验正文与版本。语义索引追赶期间可能暂时少返回结果。
- 管理端区分保存值、运行值和待重启差异，检测并发修改。修改空闲超时会重新计时。Agent 和配置变更分别反馈保存和审计结果。独立提炼执行器尚未接入控制台，相关表单只读。

## 2.4.1 — 2026-12-16

- 旧向量尚未同步时，批量过滤 SQLite 中已删除、状态不符或正文已被修改的记忆。

- 统一精确 ID、时间浏览与语义检索的状态、类型、项目、时间和标准有效性过滤。逻辑集合 ai_memory 跟随实例配置的主集合。
- 全部查询后端失败返回可重试错误 SEARCH_UNAVAILABLE (-32007)，部分失败标明 partial 和 failed_collections。
- 修正一键安装的管理端健康检查，拒绝在已有部署目录重建凭据。更新动态认证器测试。

## 2.4.0 — 2026-12-16

### Added

- **Agent 注册表**：Web 与 CLI 都能新增/编辑/启用/禁用/删除 Agent，分配工具，生成或轮换 token；注册表只保存 SHA-256 token 摘要与末四位提示，不保存明文 token。
- **动态生效**：网关与 daemon 按 mtime 热加载注册表；禁用/轮换在亚秒级生效，无需重启。
- **结构化配置**：管理端按分组展示模型/服务/存储/Qdrant/检索/外部提炼字段；可编辑字段通过独立 overrides 文件持久化，区分“立即生效”和“重启 daemon 生效”。
- **凭据编辑**：Agent token、Qdrant API Key、外部模型 API Key 均脱敏展示；新值可保存，已保存值不回显。
- **CLI 对等**：`amr-admin agents ...` 与 `amr-admin config get/set ...`。
- **同步队列改名**：投影队列/死信改为“记忆同步/同步失败”，并在界面解释 SQLite→Qdrant 的异步同步。
- **新版视觉**：深色侧边栏、结构化卡片、柔和状态色与响应式布局。

### Changed

- 旧 `credentials.json` 首次启动自动迁移为哈希注册表；原文件保留作为回滚/兼容回退。
- `allowed_agents` 降级为兼容字段，实际准入以注册表为准。
- 配置变更不再直接编辑 `config.yaml`，统一写入 `config/runtime/overrides.json`。

## 2.3.0 — 2026-12-16

### Added

- **管理控制台（`amr-admin`）**：独立 FastAPI sidecar + React 界面，默认只读总览、记忆检索/详情、候选审核、死信重放、会话与审计，以及带 CAS 校验的记忆编辑/状态流转/软删除。
- **管理端安全**：单管理员密码（scrypt）、HttpOnly/SameSite 会话、CSRF、登录限速、IP/CIDR 白名单与黑名单、TLS 证书配置（含可选客户端 CA）、证书指纹/有效期展示。
- **统一 CLI**：`./scripts/amr-admin` 提供状态、Web 初始化、改密、证书、访问列表、诊断等命令，用于 UI 不可达时恢复。
- **Agent 黑名单**：`server.denied_agents`，deny 优先于 allow。
- **版本单一来源**：`VERSION` 驱动 MCP serverInfo；新增 `CHANGELOG`。

### Changed

- 管理端与 daemon/gateway 共用镜像，通过 compose `profiles: ["admin"]` 启用；daemon 仍保持零 TCP、单写者。
- 管理动作写入 `admin_audit_log`，不记录记忆正文、令牌或私钥。

### Fixed

- Docker OCI 许可证元数据由 `MIT` 修正为 `Apache-2.0`。
- 版本号统一为 `2.3.0`（此前 `VERSION=2.1.0`、镜像 `2.2.4`、文档 `2.2.0` 并存）。

## 2.2.4 — 2026-11-21

- DeepSeek delta 修复；codex 发现 None-join 缺陷。
- 搜索契约键显式声明；2.2 检索能力（集合作用域、时间范围、有效性过滤）。

## 2.2.0 — 2026-11-21

- 集合作用域读取、时间感知检索、有效性感知过滤、空查询时间浏览。

## 2.1.0 — 2026-11-20

- 首个容器化发布；外部 Qdrant、TLS 网关、Unraid runbook、一键部署。

## 2.0.0 — 2026-11-16

- 认证 HTTPS MCP、每 Agent 独立令牌、UDS 适配器、2.x 客户端插件。
