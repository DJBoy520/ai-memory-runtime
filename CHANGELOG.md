# Changelog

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
