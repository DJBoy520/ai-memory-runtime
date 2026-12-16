# AI Memory Runtime · AMR

**让不同 AI 助手记住同一个项目，也能在决定改变后查到新答案。**

AMR 是一个可自托管的多 Agent 记忆服务。Claude Code、Codex 等 MCP 客户端共用一份有版本、来源和修订记录的项目记忆。你可以在浏览器里审核、纠正或撤销它，模型和数据都能留在自己的机器上。

[本机试用](#本机试用) · [部署到 Docker 或 Unraid](#部署到-docker-或-unraid) · [管理控制台](docs/ADMIN-CONSOLE.md) · [接入其他客户端](docs/DOC-AMR-06-MULTI-AGENT-INTEGRATION.md) · [更新记录](CHANGELOG.md)

## 换一次助手，改一次决定

假设团队在做报表导出。你可以用以下三个操作检查记忆有没有真正跨会话生效。

| 在哪里 | 你做什么 | AMR 如何处理 |
| --- | --- | --- |
| Claude Code | “在 reports 项目记录一条决定，月报只导出 CSV。” | 保存第 1 版，返回记忆 ID。向量索引在后台生成。 |
| Codex 的新会话 | “查一下 reports 项目，财务能下载哪种格式？” | 用自然语言找到这条决定，返回原来的 ID 和版本。 |
| Web 管理台 | 将决定改为“月报只导出 XLSX”，写明变更原因。 | 保存第 2 版，保留修订历史。按 ID 立即能查到 XLSX。 |

**如果向量库还没来得及更新呢？** AMR 会用 SQLite 核对搜索候选的版本、内容和状态。同步期间语义搜索可能暂缺这条答案，旧版 CSV 决定不会作为现行结果返回。按 ID 查询和按时间翻页仍能直接读取已提交的记忆。

## 为什么把项目记忆放在 AMR

- **记得住，也改得动。** 更新时检查版本，两个助手同时编辑同一条决定时，后提交者会收到冲突提示。候选记忆可以先由人审核，再写入共享库。
- **检索有依据。** 可以按项目、类型、状态和时间缩小范围，追溯原始证据和历史修订。独立标准库保留文档分块，并支持过滤已确认废止的标准。
- **故障有退路。** 正文和同步任务在同一个 SQLite 事务中提交。向量库中断后任务可重试，搜索失败会明确报错。可选的自动备份覆盖数据库、配置、身份凭据和向量集合。
- **单机就能运行。** BGE-M3 支持本地 CPU 推理。MCP 网关按 Agent 分配工具权限，管理台可单独启用。常用检索参数和运行限制支持热加载。

![AMR 管理台总览，使用隔离演示数据展示服务状态、已校验备份和记忆同步情况](docs/assets/console-2.6.png)

## 本机试用

适合有 Linux x86-64 和 Python 3.10+ 的开发机。准备好 `venv`、`pip` 和 `flock`。试用环境使用内嵌 Qdrant，首次运行会下载 CPU 版 PyTorch 和约 2.2 GB 的模型权重。

```bash
git clone --branch v2.6.0 https://github.com/DJBoy520/ai-memory-runtime.git
cd ai-memory-runtime
bash scripts/quickstart.sh --cpu
```

看到 `READY` 后保持终端运行。在另一个终端执行启动器打印的客户端接入命令，再打开新会话试试上面的例子。写入返回 `pending` 表示已经保存，稍后可用自然语言查询。[完整试用流程](scripts/quickstart-prompts.md)

## 部署到 Docker 或 Unraid

镜像 [`ckddkk/amr:2.6.0`](https://hub.docker.com/r/ckddkk/amr/tags) 包含 CPU 运行时、HTTPS MCP 网关和可选 Web 管理台。部署前准备 Docker Compose v2、OpenSSL、可用的 Qdrant 服务和 [BGE-M3 模型目录](docs/DOC-AMR-10-DOCKER-UNRAID.md)。

在仓库根目录运行以下命令。安装脚本只适用于**全新空目录**，默认使用 `~/amr-deploy`。已有实例请走[升级与备份流程](docs/RELEASE-2.6.md)。

```bash
export AMR_QDRANT_URL=http://192.0.2.50:6333     # 换成容器可访问的地址
export AMR_MODEL_DIR=/absolute/path/to/models/bge-m3
read -rsp 'Qdrant API key: ' AMR_QDRANT_API_KEY
export AMR_QDRANT_API_KEY
AMR_WITH_ADMIN=1 bash deploy/docker/oneclick.sh
unset AMR_QDRANT_API_KEY
curl --cacert ~/amr-deploy/secrets/tls/root.crt https://127.0.0.1:8443/healthz
```

| 入口 | 用途 |
| --- | --- |
| `https://部署机:8443/mcp` | 为每个客户端配置独立的 Bearer 令牌，并信任部署生成的 `secrets/tls/root.crt`。 |
| `https://部署机:8444` | 用 `admin/bootstrap-password` 中的初始密码登录，到设置中修改密码。 |

项目筛选会包含配置的通用项目，不能用来隔离不互信的团队。共享 Qdrant 时请为每套 AMR 设置独立的 `AMR_COLLECTION`。只在受信任的网络开放管理端口。

## 继续了解

| 我想做什么 | 从这里开始 |
| --- | --- |
| 接入 Agent，配置身份和工具权限 | [客户端接入](docs/DOC-AMR-06-MULTI-AGENT-INTEGRATION.md) · [Agent 管理](docs/AGENT-ACCESS-OPERATIONS.md) |
| 评估检索质量、调整热加载参数、演练恢复 | [2.6 运维指南](docs/RELEASE-2.6.md) |
| 理解写入、检索和版本冲突 | [API 契约](docs/DOC-AMR-04-API.md) · [架构设计](docs/DOC-AMR-02-ADD.md) |
| 部署与排障 | [Docker 与 Unraid](docs/DOC-AMR-10-DOCKER-UNRAID.md) · [管理控制台](docs/ADMIN-CONSOLE.md) · [文档索引](docs/README.md) |

[Apache License 2.0](LICENSE)
