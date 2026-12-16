# DOC-AMR-08: 版本线与兼容性

日期：2026-12-16
状态：2.4.x 为当前发布线；1.x / 2.0-2.2 保留历史标签。

## 两条版本线

仓库里同时存在 `v5.x` 标签和 `2.x` 版本号，它们描述不同维度：

| 版本线 | 含义 | 接入方式 |
| --- | --- | --- |
| **2.x** | 产品/接入架构版本 | 本地 UDS、MCP stdio 桥接、认证 HTTPS MCP、2.x 客户端插件 |
| **v5.x** | 历史存储/协议/可靠性版本 | SQLite SSOT、Qdrant 投影、统一 Outbox 等内部架构 |

两者不是同一条版本线；`v5.x` 标签不删除、不改写，避免破坏历史发布记录。

## 当前基线

- **发布线**：`main`（2.4.x）。
- **维护分支**：`release/2.x` 跟随 `main` 的 2.x 发布提交。
- **历史基线**：`release/1.x` 保留 1.x，只接受必要安全修复。
- **版本唯一来源**：仓库根目录 `VERSION`（当前 `2.4.0`）。
- **数据兼容**：2.4.0 无破坏性 SQLite schema 变更；新增 `admin_audit_log` 表，旧库启动时自动创建。Qdrant 集合与 `memory.*` 工具语义保持不变。
- **回滚**：镜像回退到 `2.3.0` 即可；新增审计表对旧代码无影响。任何时刻只允许一个写者。

## 版本号规则

1. `VERSION` 是运行时、Docker 标签、compose 和 oneclick 的唯一版本来源。
2. MCP `serverInfo.version` 从 `VERSION` 读取，不再硬编码。
3. 发布标签为 `v2.4.0`；Docker Hub 同步 `2.4.0`、`2.4`、`latest`。
4. 预发布使用 `v2.4.0-rc.N`，不推 `latest`。
5. 发布前运行全量 pytest、Docker 构建和 `scripts/check_version.py`。

## 分支纪律

- `main` 保持可发布；功能分支合并前跑全量测试。
- `release/2.x` 只做快进或 cherry-pick，不引入分叉。
- 1.x 安全修复走 `release/1.x`，不混入 2.x 功能。
