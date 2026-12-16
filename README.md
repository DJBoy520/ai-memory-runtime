# AI Memory Runtime (AMR)

**在 Claude Code 里存下项目决定，换到 Codex 还能接着用。**

AMR 是一个本地优先的多 Agent 记忆运行时。它把项目决策、规范和事实写入本机 SQLite，异步投影到 Qdrant 做语义检索，再通过 MCP 提供给 Claude Code、Codex、OpenClaw、Hermes、OpenCode、DSH 等客户端。换 Agent 不丢上下文，数据留在自己的机器上。

[![Release](https://img.shields.io/github/v/tag/DJBoy520/ai-memory-runtime?label=release)](https://github.com/DJBoy520/ai-memory-runtime/releases)
[![Docker](https://img.shields.io/badge/docker-ckddkk%2Famr-2496ED?logo=docker)](https://hub.docker.com/r/ckddkk/amr)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](https://github.com/DJBoy520/ai-memory-runtime/blob/main/LICENSE)

CPU 可运行 · 单机部署 · SQLite 为唯一事实源 · MCP 接入

## 它解决什么问题

- **换 Agent 就丢上下文**：Claude Code 里的决定，Codex 不知道；OpenClaw 的会话，OpenCode 读不到。AMR 把记忆从客户端里拿出来，变成所有 Agent 共用的一层。
- **聊天记录不等于记忆**：AMR 存的是结构化的事实与决策，带版本、状态、证据和来源，而不是把整段对话反复塞回上下文。
- **不想把项目记忆交给云端**：SQLite + 本地 Qdrant + 本地 BGE-M3，默认不出机器；CPU 也能跑。

## 核心能力

| 能力 | 说明 |
|:---|:---|
| 语义检索 | BGE-M3 向量 + Qdrant，支持项目、类型、状态、时间范围过滤 |
| 版本与冲突 | 乐观锁 CAS 更新、6 态生命周期、完整修订历史 |
| 证据与审核 | 会话提炼为候选，人工审核后才进入正式记忆 |
| 多 Agent 共用 | MCP stdio 桥接或认证 HTTPS，客户端只需配置一次 |
| 可靠写入 | SQLite SSOT + Outbox 异步投影，单写者保证顺序 |
| 可运维 | 健康体检、管理 CLI、指标、死信重放、对账脚本 |

## 快速开始

### 方式一：Docker（服务器 / Unraid / NAS）

前置：Docker + Compose v2、一个可用的 Qdrant（准备 API Key）、BGE-M3 模型（约 2.2 GB）、`openssl`。

镜像：`docker pull ckddkk/amr:2.5.0`（daemon、HTTPS 网关与管理控制台共用同一镜像）。

```bash
# 1. 从官方源下载模型（只需一次）
pip install -U huggingface_hub
hf download BAAI/bge-m3 \
  --include "config.json" "tokenizer.json" "tokenizer_config.json" \
           "special_tokens_map.json" "sentencepiece.bpe.model" "pytorch_model.bin" \
  --local-dir ./models/bge-m3

# 2. 一键部署（外部 Qdrant 已就绪）
curl -fsSL https://raw.githubusercontent.com/DJBoy520/ai-memory-runtime/main/deploy/docker/oneclick.sh -o oneclick.sh
AMR_QDRANT_URL=http://<qdrant-host>:6333 \
AMR_QDRANT_API_KEY=<key> \
AMR_MODEL_DIR=/absolute/path/to/models/bge-m3 \
bash oneclick.sh

# 3. 验证（oneclick 默认部署到 ~/amr-deploy）
curl --cacert ~/amr-deploy/secrets/tls/root.crt https://127.0.0.1:8443/healthz
```

`oneclick.sh` 仅用于首次安装，要求空部署目录。若要管理控制台，首次运行设置 `AMR_WITH_ADMIN=1`。升级时在原部署目录备份数据和配置，更新 Compose 镜像版本并重建服务，保留原凭据。

`oneclick.sh` 会生成 TLS 私有 CA、内部令牌、管理令牌和两个示例 Agent 凭据，启动 daemon + HTTPS MCP 网关，并等待健康检查通过。

> 镜像 `ckddkk/amr` **不内置 Qdrant、模型和任何密钥**。模型、SQLite 数据、TLS 与凭据全部通过卷挂载。
> 客户端必须信任部署目录里的 `secrets/tls/root.crt`，否则会报证书校验失败。完整步骤、共享 Qdrant 隔离和回滚见 [Docker 部署 Runbook](https://github.com/DJBoy520/ai-memory-runtime/blob/main/docs/DOC-AMR-10-DOCKER-UNRAID.md)。

### 方式二：本机 10 分钟试用

不需要 Docker，也不需要单独装 Qdrant；试用脚本会使用嵌入式本地 Qdrant。

前置：Linux x86_64、Python 3.10+（含 `venv`、`pip`、`flock`）、至少 3 GiB 可用内存、已登录的 Claude Code 和 Codex。

```bash
git clone https://github.com/DJBoy520/ai-memory-runtime.git
cd ai-memory-runtime
bash scripts/quickstart.sh --cpu
```

首次会下载 CPU 版 PyTorch 和约 2.2 GB 的 BGE-M3 权重；20 Mbit/s 下模型下载约 15 分钟。看到 `READY` 后保持终端运行，在另一个终端执行启动器打印的 `claude mcp add` 和 `codex mcp add` 命令，然后新建会话：

- 在 Claude Code：调用 `memory_create`，在 `amr-demo` 项目保存一条你确认的决定，记下返回的 `memory_id`。
- 在全新的 Codex 会话：用 `memory_search` 在 `amr-demo` 查同一条决定，核对 `memory_id`。

两端返回相同 ID 即接入成功。`pending` 表示已落盘、索引进行中；可用 `memory_get` 按 ID 立即确认。按 Ctrl-C 停止，`bash scripts/quickstart.sh --clean` 清理试用数据。完整提示词见 [quickstart-prompts.md](https://github.com/DJBoy520/ai-memory-runtime/blob/main/scripts/quickstart-prompts.md)。

## 管理控制台（可选）

2.4 起自带 `amr-admin` sidecar：浏览器里查看健康状态、检索/编辑记忆、审核候选、查看同步失败、管理 Agent 访问、编辑运行配置，并配置 TLS 证书与 IP 白/黑名单。它不是 Agent 的入口，Agent 仍走 MCP；daemon 继续零 TCP、单写者。

Agent 页面可以新增/禁用/删除 Agent、分配工具、生成或轮换 token；token 只显示一次，之后只显示末四位。运行配置按分组编辑，能立即生效的直接应用，需要重启的会明确提示。

```bash
# 已有部署需包含 compose、config、secrets、data 和 models。以下从仓库根目录执行。
export PYTHONPATH="$PWD"
ADMIN_CLI="$PWD/scripts/amr-admin"
cd ~/amr-deploy
# 1. 初始化尚未启用的管理端
mkdir -p admin agents config/runtime && chmod 700 admin agents config/runtime
printf '%s\n' '替换成至少12位的强密码' > /tmp/amr-admin-password
chmod 600 /tmp/amr-admin-password
"$ADMIN_CLI" web init \
  --data-dir "$PWD/admin" \
  --password-file /tmp/amr-admin-password \
  --allow 127.0.0.1/32 \
  --allow 192.0.2.0/24

# 2. 写入 compose 环境（示例：LAN 8444 + 复用网关证书）
cat >> .env <<'EOF'
AMR_VERSION=2.5.0
AMR_ADMIN_HOST_IP=192.0.2.10
AMR_ADMIN_PORT=8444
AMR_ADMIN_TLS_ENABLED=1
AMR_ADMIN_TLS_CERT_FILE=/etc/amr/secrets/tls/server-chain.crt
AMR_ADMIN_TLS_KEY_FILE=/etc/amr/secrets/tls/server.key
EOF

# 3. 启动
docker compose --profile admin up -d
```

访问 `https://<部署机>:8444`。默认只监听回环；对外暴露前务必配置 TLS 和访问列表。密码、证书、访问列表都可在界面“设置”中修改，也可用 `./scripts/amr-admin web ...` 在 UI 不可达时恢复。完整安全模型与接口见 [管理控制台文档](https://github.com/DJBoy520/ai-memory-runtime/blob/main/docs/ADMIN-CONSOLE.md)。

## 接入已有实例

支持 stdio 的客户端（Claude Desktop、Claude Code、OpenClaw 等）用桥接脚本接入：

```json
{
  "mcpServers": {
    "ai-memory": {
      "command": "/bin/bash",
      "args": ["/absolute/path/ai-memory-runtime/scripts/mcp-bridge.sh"],
      "env": { "AMR_SOURCE_AGENT": "openclaw" }
    }
  }
}
```

- `AMR_SOURCE_AGENT` 必须在服务端 `server.allowed_agents` 白名单中，不能由请求载荷伪造。
- 支持远程 MCP 的客户端直接连接 HTTPS 网关的 `/mcp`；只支持 stdio 的客户端用桥接器。
- 客户端矩阵与逐客户端配置见 [多 Agent 接入指南](https://github.com/DJBoy520/ai-memory-runtime/blob/main/docs/DOC-AMR-06-MULTI-AGENT-INTEGRATION.md)。

## 常用 MCP 工具

| 工具 | 用途 |
|:---|:---|
| `memory_create` | 创建记忆，立即落盘，返回 `projection_status` |
| `memory_search` | 单 ID 查询、时间分页及语义检索，支持项目、集合、时间范围和状态过滤 |
| `memory_get` | 按 ID 强一致读取 |
| `memory_update` | CAS 更新，必须带 `expected_version` 和 `change_reason` |
| `memory_history` | 查看修订历史 |
| `memory_delete` | 软删除，异步清理向量索引 |
| `memory_candidates` / `memory_approve_candidate` | 列出并审核有证据的候选 |
| `session_checkpoint` / `session_get_handoff` | 写入 / 读取项目交接 |
| `memory_ingest_session` | 批量归档会话原始消息 |

完整工具清单、参数约束和错误码见 [API 契约](https://github.com/DJBoy520/ai-memory-runtime/blob/main/docs/DOC-AMR-04-API.md) 和 [amr-memory skill](https://github.com/DJBoy520/ai-memory-runtime/blob/main/skills/amr-memory/SKILL.md)。

## 工作原理

```text
Claude Code / Codex / OpenClaw / Hermes / OpenCode / DSH
                    │  MCP (stdio 或 HTTPS)
                    ▼
              AMR daemon
        ┌───────────┴────────────┐
        ▼                        ▼
  SQLite SSOT              OutboxWorker
  memories / revisions      │  BGE-M3 向量化
  projection outbox         ▼
                          Qdrant
```

- **写**：记忆正文与 Outbox 任务在同一个 SQLite 事务提交，立即返回 `pending`，不等待向量索引。
- **读取当前记忆**时，`memory_get`、主集合单 ID 搜索和时间浏览从 SQLite 读取已提交内容。语义搜索先查询 Qdrant，再批量核对 SQLite。索引追赶时可能暂缺新内容，旧版本也会被过滤。
- **投影**：同机只允许一个 OutboxWorker 持有 `flock`，避免并发写 Qdrant 导致版本乱序。
- **状态**：`ACTIVE`、`PENDING_VERIFY`、`CONFLICT`、`HISTORICAL`、`TEMPORARY`、`DELETED`。

## 运维与安全

```bash
# 健康体检：0=HEALTHY, 1=DEGRADED, 2=UNHEALTHY
.venv/bin/python scripts/amr_doctor.py

# 管理 CLI（走独立 admin UDS，不监听网络端口）
./scripts/amr-admin status
./scripts/amr-admin metrics
./scripts/amr-admin dead-letters
./scripts/amr-admin replay
./scripts/amr-admin web doctor
```

- 业务 socket 与管理 socket 默认权限 `0600`，仅本用户可访问；daemon 不开放 TCP。
- Docker 网关只暴露 HTTPS MCP；管理 UDS 不对外。
- 密钥、TLS 私钥、SQLite 数据、模型都不进镜像，也不进 Git。
- 备份至少覆盖 `data/sessions.db` 和 Qdrant 快照；恢复步骤见 [运维手册](https://github.com/DJBoy520/ai-memory-runtime/blob/main/docs/OPERATIONS.md)。

## 版本说明

当前发布线为 **2.5.x**，Docker 镜像 `ckddkk/amr:2.5.0`。`2.x` 是接入架构版本（HTTPS MCP、适配器、客户端插件）；历史上 `v5.x` 标签描述的是内部存储/协议版本，两者不是同一条版本线。详见 [版本线说明](https://github.com/DJBoy520/ai-memory-runtime/blob/main/docs/DOC-AMR-08-VERSIONING.md)。

## 文档

- [10 分钟试用提示词](https://github.com/DJBoy520/ai-memory-runtime/blob/main/scripts/quickstart-prompts.md)
- [接口与协议契约](https://github.com/DJBoy520/ai-memory-runtime/blob/main/docs/DOC-AMR-04-API.md)
- [系统架构设计](https://github.com/DJBoy520/ai-memory-runtime/blob/main/docs/DOC-AMR-02-ADD.md)
- [Docker 部署与 Unraid Runbook](https://github.com/DJBoy520/ai-memory-runtime/blob/main/docs/DOC-AMR-10-DOCKER-UNRAID.md)
- [多 Agent 接入指南](https://github.com/DJBoy520/ai-memory-runtime/blob/main/docs/DOC-AMR-06-MULTI-AGENT-INTEGRATION.md)
- [部署与运维手册](https://github.com/DJBoy520/ai-memory-runtime/blob/main/docs/OPERATIONS.md)
- [变更记录](https://github.com/DJBoy520/ai-memory-runtime/blob/main/CHANGELOG.md)
- [完整文档索引](https://github.com/DJBoy520/ai-memory-runtime/blob/main/docs/README.md)

## 许可证

[Apache License 2.0](https://github.com/DJBoy520/ai-memory-runtime/blob/main/LICENSE)
