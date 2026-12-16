# AMR 部署与运维手册

面向已经决定自建 AMR 的运维者。快速试用见根目录 [README](../README.md)；Docker / Unraid 生产部署见 [DOC-AMR-10-DOCKER-UNRAID](DOC-AMR-10-DOCKER-UNRAID.md)。

## 1. 本机安装

```bash
git clone https://github.com/DJBoy520/ai-memory-runtime.git
cd ai-memory-runtime

python3 -m venv .venv
.venv/bin/pip install --upgrade pip
.venv/bin/pip install -r requirements.txt

cp config/config.example.yaml config/config.yaml
chmod 600 config/config.yaml
```

启动方式二选一：

```bash
# 前台（开发调试）
PYTHONPATH=. .venv/bin/python src/main.py

# systemd 用户服务（生产推荐）
mkdir -p ~/.config/systemd/user
cp systemd/amr.service ~/.config/systemd/user/
# 按实际仓库路径修改 ExecStart/WorkingDirectory
systemctl --user daemon-reload
systemctl --user enable --now amr.service
systemctl --user status amr.service
```

启动后先跑体检：

```bash
.venv/bin/python scripts/amr_doctor.py
.venv/bin/python scripts/amr_doctor.py --json   # 给监控 / CI 用
```

退出码：`0=HEALTHY`、`1=DEGRADED`、`2=UNHEALTHY`。

## 2. 配置要点

配置位于 `config/config.yaml`，权限必须是 `0600`，否则 daemon 会拒绝或自动修正。

| 配置项 | 说明 |
|:---|:---|
| `model.device` | 默认 `cpu`；NVIDIA GPU 可设 `cuda` / `cuda:0`，不可用时回退 CPU |
| `model.preload_on_start` | 生产建议 `true`，避免首个请求等待模型加载 |
| `model.idle_timeout_seconds` | 默认 `0`（常驻）；正整数表示空闲后卸载 |
| `server.business_socket` | 业务 UDS，默认 `$XDG_RUNTIME_DIR/qdrant-bge.sock` |
| `server.admin_socket` | 管理 UDS，默认 `$XDG_RUNTIME_DIR/qdrant-bge-admin.sock` |
| `server.allowed_agents` | 允许接入的 Agent 白名单，大小写不敏感 |
| `storage.sqlite_path` | SQLite SSOT，默认 `data/sessions.db` |
| `qdrant.url` / `api_key` | 外部 Qdrant 地址与密钥 |
| `qdrant.collections[0]` | 写入主集合；实验实例改这里即可整体隔离 |

CPU 使用 FP32，CUDA 使用 FP16；两种模式共享同一个 BGE-M3 模型和同一份记忆库。

## 3. 管理 CLI

管理命令走独立 admin socket，不开放网络端口；推荐使用统一入口 `./scripts/amr-admin`：

```bash
./scripts/amr-admin status
./scripts/amr-admin metrics
./scripts/amr-admin collections
./scripts/amr-admin dead-letters --limit 50
./scripts/amr-admin replay                 # 重放全部死信
./scripts/amr-admin replay --ids 12 13     # 只重放指定任务
./scripts/amr-admin load
./scripts/amr-admin unload
```

### 3.1 管理控制台

2.3.0 起可选启用 `amr-admin` sidecar（浏览器管理界面）。初始化密码与访问列表、查看诊断：

```bash
./scripts/amr-admin web init --data-dir admin --password-file /path/to/password \
  --allow 127.0.0.1/32 --allow 192.0.2.0/24
./scripts/amr-admin web show
./scripts/amr-admin web doctor
./scripts/amr-admin web cert --cert server-chain.crt --key server.key
./scripts/amr-admin web access --allow 127.0.0.1/32 --allow 192.0.2.0/24
```

### 3.2 Agent 与运行配置（2.4.0）

```bash
./scripts/amr-admin agents list
./scripts/amr-admin agents add <id> --template codex
./scripts/amr-admin agents disable <id>
./scripts/amr-admin agents rotate <id>          # 新 token 只显示一次
./scripts/amr-admin agents rm <id> --yes
./scripts/amr-admin config get
./scripts/amr-admin config set search.default_score_threshold=0.6
```

调度目录：

```text
agents/registry.json              # 0600，仅存 token 哈希
config/runtime/overrides.json     # 0600，Web/CLI 修改的配置
```

`credentials.json` 首次启动自动迁移；原文件保留作为回滚/兼容回退。

启动方式、TLS 与 compose profile 见 [ADMIN-CONSOLE](ADMIN-CONSOLE.md) 和 [Docker runbook](DOC-AMR-10-DOCKER-UNRAID.md)。管理端配置保存在 `$AMR_ADMIN_DATA_DIR/admin.json`（0600）；证书/端口变更需重启容器。

容器部署时，在容器内执行同样的命令；`AMR_ADMIN_TOKEN_FILE` 指向管理令牌文件。

## 4. 备份与恢复

**备份顺序**（先停写，再备份，避免 SQLite 与 Qdrant 不一致）：

1. 停止客户端写入（adapter / gateway）。
2. 等 Outbox 排空，`dead-letters` 为空。
3. 用 SQLite 在线备份，不要直接拷贝正在写的 `-wal` 文件：
   ```bash
   sqlite3 data/sessions.db ".backup '/backup/sessions-$(date +%F).db'"
   sqlite3 /backup/sessions-$(date +%F).db "PRAGMA integrity_check;"
   ```
4. 对 Qdrant 生产集合创建快照：
   ```bash
   curl -X POST "http://<qdrant>:6333/collections/ai_memory/snapshots" \
        -H "api-key: <key>"
   ```
5. 归档 `config/`、`config/runtime/`、`agents/`、`secrets/`、`admin/admin.json`、`.env`（密钥、token 哈希与密码哈希单独加密保存）。

**恢复**：停 daemon → 删除目标目录残留的 `sessions.db-wal` / `-shm` → 用备份文件原子替换 `sessions.db` → 跑 `PRAGMA integrity_check` → 恢复 Qdrant 快照 → 启动并跑 `amr_doctor.py`。

## 5. 常见问题

| 症状 | 原因 | 处理 |
|:---|:---|:---|
| `ModuleNotFoundError: No module named 'config'` | 没用项目虚拟环境或缺少 `PYTHONPATH` | 用 `.venv/bin/python`；或 `PYTHONPATH=.`；MCP 配置优先用 `scripts/mcp-bridge.sh` |
| `ConnectionRefusedError` / `Socket not found` | daemon 未启动，或客户端与服务端不在同一用户会话 | `systemctl --user status amr.service`；确认 `XDG_RUNTIME_DIR` 一致 |
| 启动立即退出，退出码 `3` | 另一个 AMR 实例持有 Outbox `flock` | 同机只允许一个 Worker；检查残留进程或隔离 `XDG_RUNTIME_DIR` |
| `[-32003] MODEL_UNAVAILABLE` | BGE-M3 正在加载 | 等待数秒；生产设 `model.preload_on_start: true` |
| `[-32002] VERSION_CONFLICT` | 更新时 `expected_version` 已过期 | 先 `memory_get` 取最新版本，合并后重试 |
| `[-32005] AGENT_UNAUTHORIZED` | Agent 不在白名单 | 加入 `server.allowed_agents` 并重启 |
| `[-32006] IDEMPOTENCY_CONFLICT` | 同一个 `idempotency_key` 提交了不同内容 | 重试必须使用完全相同的载荷；新操作换 UUID |
| 刚 create 完 search 不到 | Outbox 异步投影尚未完成 | 等数十到数百毫秒；需要立即确认用 `memory_get` |
| MCP Schema 枚举报错 | 传了旧版小写状态 | 使用 `ACTIVE` / `PENDING_VERIFY` / `CONFLICT` / `HISTORICAL` / `TEMPORARY` / `DELETED` |
| 客户端报证书错误 | 未信任部署的私有 CA | 把 `secrets/tls/root.crt` 加入系统信任库，或设置 `SSL_CERT_FILE` / `NODE_EXTRA_CA_CERTS` |

## 6. 多实例边界

- **单机单 Worker**：同一台宿主机只能有一个 daemon 持有同一个 `amr-outbox.lock`。测试 / 多环境实例必须隔离 `XDG_RUNTIME_DIR`、SQLite 路径和 Qdrant 集合。
- **读写分离**：写入只依赖本地 SQLite；Qdrant 闪断或重启不会阻塞 `memory_create`。Qdrant 恢复后 Outbox 自动重试。
- **不要两个实例写同一份 SQLite**：SQLite 是 SSOT，多写会导致账本分叉；迁移或切换时必须先停写。
- **项目隔离不是安全隔离**：`project_id` 是数据作用域；同一服务上的 Agent 凭据白名单只限制工具，不限制项目数据。需要强隔离时拆独立实例和独立集合。

## 7. 相关文档

- [接口契约](DOC-AMR-04-API.md)
- [多 Agent 接入](DOC-AMR-06-MULTI-AGENT-INTEGRATION.md)
- [Docker / Unraid 部署](DOC-AMR-10-DOCKER-UNRAID.md)
- [版本线说明](DOC-AMR-08-VERSIONING.md)
- [完整文档索引](README.md)
