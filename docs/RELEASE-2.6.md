# AMR 2.6 运维指南

[返回首页](../README.md) · [管理控制台](ADMIN-CONSOLE.md) · [Docker 与 Unraid](DOC-AMR-10-DOCKER-UNRAID.md)

## 从已有 2.5 实例升级

在部署目录操作，保留原来的凭据、挂载和项目名。先确认数据库完整、队列没有积压，留存原镜像版本、Compose 文件、配置、注册表、密钥、SQLite 一致性备份和独立知识库快照。需要回退服务时选回原镜像，避免直接覆盖升级后的数据库。不要在已有目录重跑首次安装脚本。

如果 Compose 用 `AMR_VERSION` 插值，把部署目录的 `.env` 改为 `AMR_VERSION=2.6.0`。如果一键安装生成的是固定标签，改动 `docker-compose.yml` 中全部 AMR 镜像行。检查 `docker compose --profile admin config --images`，确认三个应用服务都使用 `ckddkk/amr:2.6.0`。未启用管理台的实例可去掉 `--profile admin`。

```bash
docker pull ckddkk/amr:2.6.0
docker compose --profile admin up -d --wait --wait-timeout 240
docker compose --profile admin ps
```

在总览核对版本、模型、记忆数、队列和降级状态。用已有客户端核对一条已知记忆的语义搜索、ID 查询和时间浏览结果。以下备份服务按需启用。

## 自动备份

适用于标准 Docker 目录布局、单节点外部 Qdrant 和 `data/sessions.db`。备份进程以 UID 1000 运行，需要读取部署文件、在线 SQLite 和配置中所有集合的权限。Qdrant API Key 必须能创建、下载和删除集合快照。备份任务只清理自己创建的临时快照。每个集合使用独立快照，跨集合没有全局事务保证。

把仓库的 [backup.compose.yml](../deploy/docker/backup.compose.yml) 放在原 `docker-compose.yml` 旁。以下命令适用于已开启管理端的实例。

```bash
install -d -m 700 -o 1000 -g 1000 backups/automated backups/automated/status
export COMPOSE_FILE=docker-compose.yml:backup.compose.yml
docker compose --profile admin up -d --wait --wait-timeout 660
docker compose logs --tail 20 amr-backup
```

以后继续使用这两份 Compose 文件。只启动主文件会使管理端失去备份状态挂载。备份容器等待 daemon 健康，首次运行即备份。默认每 86400 秒执行一次，保留最近 7 份已验证备份。可在 `.env` 中调整 `AMR_BACKUP_INTERVAL`（至少 60 秒）和 `AMR_BACKUP_KEEP`（至少 1），重建备份容器生效。失败后最长 15 分钟重试。手工备份也参与保留策略，长期归档应复制到轮换目录之外。

```bash
docker compose exec -T amr-backup python -m src.backup create
docker compose exec -T amr-backup python -m src.backup verify /backups/替换成备份目录名
```

每份备份包含 SQLite 在线副本、配置与运行覆盖、Agent 注册表、管理设置、凭据、Compose 文件及配置中的 Qdrant 集合快照。主集合快照期间若 SQLite 有其他连接提交，或备份期间配置发生变化，本次任务放弃发布并等待重试。校验检查文件清单、SHA-256、SQLite 完整性和记忆数。总览显示上次成功时间和备份规模。超过计划时间一小时仍未成功会提示逾期。

**备份含明文密钥、令牌和私有记忆。** 输出在 `backups/automated`，与主机同盘的备份无法应对整机丢失。限制目录访问，另行加密复制到异机。校验和用于发现损坏，恢复只使用可信备份。模型权重及外部执行器不在包内。常规容量估算按每日完整快照乘以保留数，再预留至少一份新备份和 Qdrant 临时空间。

## 一条命令恢复到隔离环境

先准备一台空的、兼容源快照版本的 Qdrant 单节点服务，提供容器可达的新地址。准备新目录用于恢复，提前检查可用空间。命令会先验证备份，再上传集合快照，核对点数并恢复 SQLite 和配置。原实例地址、已有集合和已经存在的目标目录都会被拒绝。

```bash
bundle="$PWD/backups/automated/替换成备份目录名"
install -d -m 700 -o 1000 -g 1000 recovery
read -rsp 'Recovery Qdrant key: ' AMR_RESTORE_API_KEY
export AMR_RESTORE_API_KEY
docker run --rm -e AMR_RESTORE_API_KEY \
  -v "$bundle:/saved:ro" -v "$PWD/recovery:/recovery" \
  ckddkk/amr:2.6.0 python -m src.backup restore /saved \
  --to /recovery/restored --url http://192.0.2.60:6333
unset AMR_RESTORE_API_KEY
```

恢复过程会把新 Qdrant 地址与密钥写入恢复目录，清除覆盖文件中相应的旧值。上传中断时，新 Qdrant 可能已有部分集合，重试请换用空目标。程序不会删除目标集合或自动切换线上流量。首次启动恢复实例前，核对模型挂载、端口、容器名、Compose 项目名与证书。避免在原机直接使用相同的容器名和端口。验证一条现行决策、一条已撤销决策和独立知识库分块后再考虑切换。

## 哪些设置立即生效

使用管理台的“设置 → 系统配置”，或通过管理端 CLI 修改。直接修改基础 YAML 需要重启。热加载只影响后续操作，正在处理的请求沿用其原有帧限制。

| 组件 | 可以在线修改 |
| --- | --- |
| 检索 | 默认分数阈值、通用项目列表、时区 |
| 模型 | 空闲卸载时间、单批大小、队列上限 |
| 存储 | SQLite 忙等待毫秒数、幂等记录保留天数 |
| 服务 | daemon 业务和管理端的帧大小、停机排空时间 |
| Qdrant | 请求超时、是否优先 gRPC。新连接先探测，已发出的调用结束后释放旧连接。 |

```bash
docker compose exec -T amr-admin python -m src.admin.cli config get
docker compose exec -T amr-admin python -m src.admin.cli config set model.max_batch=12 storage.busy_timeout=5000
```

设备、精度、启动预加载、最大 token 长度和 Qdrant 密钥仍需重启 daemon。嵌入式 Qdrant 没有远端连接参数。Web 保存会核对配置修订号，发生冲突请刷新并核对差异。管理面板显示保存值与当前值，未接入的外部提炼执行器保持只读。

## 复跑检索质量评测

在源码目录使用已安装项目依赖的 Python 环境和本地 BGE-M3 模型运行。脚本新建临时 SQLite 和内嵌 Qdrant，经过实际模型、投影队列与读取服务。评测结束后删除临时数据。

```bash
python scripts/eval_runtime.py --model ./models/bge-m3 --device cpu --json /tmp/amr-quality.json
```

[样本集](../tests/golden/runtime.json) 包含 12 个现行事实，每个配两道改写问题和一次 ID 查询。另有两条撤销后尚未同步的旧向量、一个异项目干扰项和六道无答案问题。总共 44 次查询。默认要求语义首条命中率至少 80%，前五条召回率至少 95%，高分无答案误报率至多 20%。项目越界、错误 ID、非 ACTIVE 状态或命中标记禁止返回的记录都会令门禁失败。未达标返回退出码 2。

报告中 `categories.semantic` 单独统计语义表现，`no_result_return_rate` 统计无答案时出现任何候选的比例。高分误报以 `--noise-threshold` 为界，默认 0.60。报告的 `thresholds` 展示不同阈值下的取舍，不更改线上配置。合成样本用于发现回归，生产阈值需要在自己的真实问法和负例上验证。延迟是预热后单进程服务调用耗时，不包含网关和网络。
