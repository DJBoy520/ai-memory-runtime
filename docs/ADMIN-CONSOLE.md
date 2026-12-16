# AMR 管理控制台（2.3.0）设计与接口契约

状态：2.6.0 已实现。管理控制台是**人类运维入口**，不替代 Agent 使用的 MCP。
daemon 继续保持零 TCP、单写者；控制台是独立 sidecar，通过 admin UDS 访问 daemon。

## 1. 边界

- 浏览器 → `amr-admin`（FastAPI + React 静态资源）→ admin UDS → daemon。
- 管理端只通过 admin RPC 读写业务数据，不直接打开 SQLite。
- 默认只监听 `127.0.0.1`；对外必须经过 TLS + 访问控制。
- 单管理员账号，不做多用户 / RBAC。
- 证书、密码、访问列表属于管理端自身配置，不写入 daemon `config.yaml`。

## 2. 进程与目录

```text
AMR_ADMIN_SOCKET=/run/amr/qdrant-bge-admin.sock
AMR_ADMIN_TOKEN_FILE=/etc/amr/secrets/admin.token
AMR_ADMIN_DATA_DIR=/data/amr-admin       # 0700，保存 admin.json 与可选的 tls/
AMR_AGENT_REGISTRY_FILE=/etc/amr/agents/registry.json   # 2.4，agent token 哈希
AMR_CONFIG_OVERRIDES_FILE=/etc/amr/runtime/overrides.json # 2.4，配置 overrides
AMR_ADMIN_HOST=127.0.0.1
AMR_ADMIN_PORT=8080
AMR_ADMIN_PASSWORD / AMR_ADMIN_PASSWORD_FILE   # 首次启动 bootstrap
AMR_ADMIN_TLS_ENABLED=0
AMR_ADMIN_TLS_CERT_FILE=
AMR_ADMIN_TLS_KEY_FILE=
AMR_ADMIN_TLS_CLIENT_CA_FILE=
AMR_ADMIN_TLS_REQUIRE_CLIENT_CERT=0
```

`admin.json`（0600）：

```json
{
  "version": 1,
  "auth": {"password_hash": "scrypt$...", "session_ttl_seconds": 43200},
  "tls": {"enabled": false, "cert_file": "", "key_file": "", "client_ca_file": "", "require_client_cert": false},
  "access": {"allow_cidrs": ["127.0.0.1/32", "::1/128"], "deny_cidrs": [], "trusted_proxies": []}
}
```

## 3. 安全要求

1. 密码使用 `hashlib.scrypt`（随机 salt，常量时间比较）；没有密码时 fail closed。
2. 登录成功创建服务端 session；Cookie `HttpOnly`、`SameSite=Strict`、`Path=/`，TLS 时 `Secure`。
3. 所有写请求必须带 `X-CSRF-Token`；token 每个 session 独立。
4. 登录失败按 IP 限速；默认 5 次 / 5 分钟。
5. IP 访问控制：deny 优先；allow 为空表示不限制；支持 IPv4/IPv6 CIDR。
6. 保存访问列表时，如果会屏蔽当前请求 IP，必须显式 `confirm_lockout=true`。
7. 证书上传：PEM 解析、私钥与证书公钥匹配、有效期检查；私钥不写日志、不返回前端。
8. TLS 配置变更标记 `restart_required=true`；不自动重启，避免把自己锁死。
9. 响应头：CSP、`X-Content-Type-Options: nosniff`、`X-Frame-Options: DENY`、`Referrer-Policy: no-referrer`。
10. 管理端动作写 `admin_audit_log`；不记录记忆正文、令牌、私钥。

## 3.1 Agent 注册表（2.4）

`registry.json` 只保存 `token_hash`（SHA-256）和末四位 `token_hint`，不保存明文 token；网关与 daemon 按 mtime 热加载。Web 与 CLI 共用同一注册表，支持新增、删除、启停、工具授权、token 生成/轮换；新 token 只展示一次。

## 4. Admin RPC（daemon 端）

在现有 `dispatch_admin_rpc` 上新增，全部走 admin UDS：

| 方法 | 说明 |
|:---|:---|
| `admin.overview` | 版本、模型状态、SQLite/Qdrant 健康、计数、outbox、候选数 |
| `admin.projects` | 去重项目列表（memories/sessions） |
| `admin.memories.list` | 分页 + `q`/`project_id`/`type`/`status` 过滤 |
| `admin.memories.get` | 记忆详情 + revisions + audit + evidence |
| `admin.memories.update` | CAS 更新，body: `memory_id/content/expected_version/change_reason/actor` |
| `admin.memories.status` | 状态流转，body: `memory_id/status/superseded_by?/actor` |
| `admin.memories.delete` | 软删除，body: `memory_id/reason/actor` |
| `admin.candidates.list` | 按 `project_id` 列出待审候选 |
| `admin.candidates.approve` | `candidate_id/project_id/evidence_digest/expected_version?/change_reason?/actor` |
| `admin.candidates.reject` | `candidate_id/project_id/reason/actor` |
| `admin.outbox.summary` | 各状态计数、最老 pending 时长 |
| `admin.config.get` | 结构化运行配置与可编辑元数据 |
| `admin.config.update` | 校验并持久化配置 overrides；即时/重启生效 |
| `admin.audit.record` | 管理端 Agent 操作审计 |
| `admin.outbox.dead_letters` | 死信列表（复用现有） |
| `admin.outbox.replay` | 重放（复用现有） |
| `admin.sessions.list` | 会话列表 + 消息数 |
| `admin.sessions.get` | 会话、消息（前 500 条）、checkpoint |
| `admin.audit.list` | 管理审计 + 记忆审计，按时间倒序 |
| `admin.system.info` | 版本、脱敏配置、allowed/denied agents、集合 |
| `admin.collections` / `admin.snapshot` / `admin.status` / `admin.load` / `admin.unload` / `status.metrics` | 已有 |

错误：沿用 JSON-RPC 错误；管理端映射为 HTTP 400/404/409/502。不要向前端返回 token、私钥、完整配置。

## 5. HTTP API

前缀 `/api`，除 `/healthz` 与 `/api/auth/login` 外全部要求 session。
所有写接口要求 `X-CSRF-Token`。

| 方法与路径 | 说明 |
|:---|:---|
| `GET /healthz` | 进程存活（不含敏感信息） |
| `POST /api/auth/login` | `{password}`，成功设置 Cookie 并返回 `{csrf_token}` |
| `POST /api/auth/logout` | 清 session |
| `GET /api/auth/me` | `{authenticated, csrf_token}` |
| `GET /api/overview` | 控制台总览 |
| `GET /api/projects` | 项目列表 |
| `GET /api/memories` | `q/project_id/type/status/limit/offset` |
| `GET /api/memories/{id}` | 详情 |
| `POST /api/memories/{id}/update` | `{content, expected_version, change_reason}` |
| `POST /api/memories/{id}/status` | `{status, superseded_by?}` |
| `DELETE /api/memories/{id}` | `{reason}` |
| `GET /api/candidates?project_id=` | 候选列表 |
| `POST /api/candidates/{id}/approve` | `{project_id, evidence_digest, expected_version?, change_reason?}` |
| `POST /api/candidates/{id}/reject` | `{project_id, reason}` |
| `GET /api/outbox` | 汇总 |
| `GET /api/outbox/dead-letters?limit=` | 死信 |
| `POST /api/outbox/replay` | `{task_ids?}` |
| `GET /api/sessions?project_id=&agent=&limit=&offset=` | 会话列表 |
| `GET /api/sessions/{id}` | 会话详情 |
| `GET /api/audit?limit=&memory_id=` | 审计 |
| `GET /api/system` | 系统与模型信息 |
| `POST /api/system/model/load` / `unload` | 模型显存控制 |
| `GET /api/settings` | 管理端设置（密码不返回） |
| `GET /api/settings/cert` | 证书 subject/issuer/SAN/有效期/指纹 |
| `POST /api/settings/tls` | `{cert_pem, key_pem, client_ca_pem?, require_client_cert?}` |
| `PUT /api/settings/access` | `{allow_cidrs, deny_cidrs, trusted_proxies, confirm_lockout?}` |
| `POST /api/settings/password` | `{current_password, new_password}` |
| `GET /api/agents` | Agent 列表、模板、工具目录（不含 token/hash） |
| `POST /api/agents` | 新建 Agent；返回一次 token |
| `PATCH /api/agents/{id}` | 启停、显示名、工具 |
| `POST /api/agents/{id}/rotate` | 轮换 token；返回一次新 token |
| `DELETE /api/agents/{id}?reason=` | 删除 Agent |
| `GET /api/agents/export` | 导出定义与 token 哈希（可恢复，按敏感文件保管） |
| `POST /api/agents/import` | 导入 Agent 定义 |
| `GET /api/config` | 字段化运行配置 |
| `PATCH /api/config` | `{updates:{key:value}}`；返回 restart_required |
| `GET /api/collections` | 集合点数 |
| `POST /api/collections/{name}/snapshot` | 创建快照 |

## 6. 前端页面（MVP）

1. 登录页。
2. 总览：健康卡片、状态分布、项目、候选、outbox、模型、版本。
3. 记忆：搜索/过滤、分页表、详情抽屉、CAS 编辑、状态流转、软删除。
4. 候选：待审列表、证据、目标 diff、批准/拒绝。
5. 投影：outbox 汇总、死信、重放。
6. 设置：IP 白/黑名单、TLS 证书查看/替换、修改密码；系统信息与模型 load/unload。
7. 会话 / 审计：只读列表（Phase 1 可后置，接口先留）。

## 7. CLI

`./scripts/amr-admin` 统一入口：

```bash
./scripts/amr-admin status
./scripts/amr-admin web init --password-file /path
./scripts/amr-admin web passwd
./scripts/amr-admin web cert --cert server-chain.crt --key server.key [--client-ca root.crt]
./scripts/amr-admin web access --allow 127.0.0.1/32 --allow 192.0.2.0/24 --deny 0.0.0.0/0
./scripts/amr-admin web show
./scripts/amr-admin web doctor
```

CLI 直接读写 `AMR_ADMIN_DATA_DIR/admin.json`，用于 UI 不可达时的恢复；不做隐式服务重启。

## 8. 部署

compose 增加 `amr-admin` 服务，profile `admin`：

- 镜像同 `ckddkk/amr:2.3.0`
- 绑定 `127.0.0.1:8080` 或部署机 LAN IP
- 挂载 `amr-run`、`secrets/`（只读）、`data/`（只读，供未来只读查询；MVP 走 RPC 可不挂）、`admin/`
- 使用现有网关证书时设置 TLS 环境变量，端口 8444
- 不自动重启服务；证书/端口变更由 compose restart 生效

Unraid 生产：`AMR_ADMIN_HOST_IP=192.0.2.10`，HTTPS 8444，复用 `server-chain.crt` / `server.key`；只开内网，不做 WAN 映射。

## 2.5 配置与审计

`GET /api/config` 返回保存修订号 `version`、待重启键 `restart_required` 和各字段的保存值 `value`、运行值 `effective`、差异标志 `pending`。密钥的两个值均不回显。Web 保存时提交 `expected_version`。版本冲突后刷新再提交。重启后刷新即可核对已加载的值。独立提炼脚本使用自己的配置文件，Web 只读展示 daemon 的提炼设置。

Agent 和配置写请求成功后，`audit_recorded=false` 表示未确认审计写入。请保管新凭据并核对审计记录，避免再次轮换。当前不会自动补写。

## 2.6 热加载与备份

总览从可选备份服务的只读状态目录获取上次成功时间、记忆及集合数量。系统配置新增 8 个可热加载字段。详见[在线调整和恢复演练](RELEASE-2.6.md)。
