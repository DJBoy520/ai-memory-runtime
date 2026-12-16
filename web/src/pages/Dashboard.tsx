import {
  ArrowRightOutlined,
  CloudServerOutlined,
  DatabaseOutlined,
  FileSearchOutlined,
  FolderOpenOutlined,
  ReloadOutlined,
  RobotOutlined,
  TeamOutlined,
} from '@ant-design/icons';
import {
  Alert,
  Button,
  Card,
  Col,
  Descriptions,
  Empty,
  Row,
  Skeleton,
  Space,
  Statistic,
  Tag,
  Tooltip,
  Typography,
} from 'antd';
import { useCallback, useEffect, useMemo, useState, type ReactNode } from 'react';
import { useNavigate } from 'react-router-dom';
import { api, getErrorMessage } from '../api';
import PageHeader from '../components/PageHeader';
import {
  HealthTag,
  MEMORY_STATUSES,
  MEMORY_STATUS_META,
  ModelStateTag,
} from '../components/StatusTag';
import type { Overview, ProjectSummary } from '../types';
import {
  formatBytes,
  formatDateTime,
  formatDuration,
  formatPercent,
} from '../utils';

const STATUS_HEX: Record<string, string> = {
  ACTIVE: '#16a34a',
  PENDING_VERIFY: '#d97706',
  CONFLICT: '#dc2626',
  HISTORICAL: '#64748b',
  TEMPORARY: '#2563eb',
  DELETED: '#94a3b8',
};

function statusColor(status: string): string {
  return STATUS_HEX[status] ?? '#9333ea';
}

function statusLabel(status: string): string {
  return MEMORY_STATUS_META[status]?.label ?? status;
}

interface HealthCardProps {
  title: string;
  icon: ReactNode;
  tag: ReactNode;
  detail: string;
  hint?: string;
}

function HealthCard({ title, icon, tag, detail, hint }: HealthCardProps) {
  return (
    <Card className="health-card" size="small" variant="borderless">
      <div className="health-head">
        <span className="health-icon">{icon}</span>
        {tag}
      </div>
      <div className="health-name">{title}</div>
      <div className="health-detail" title={detail}>
        {detail || '—'}
      </div>
      {hint ? <div className="health-hint">{hint}</div> : null}
    </Card>
  );
}

interface StatCardProps {
  title: string;
  value: number | string | undefined;
  icon: ReactNode;
  footer?: ReactNode;
  action?: ReactNode;
}

function StatCard({ title, value, icon, footer, action }: StatCardProps) {
  return (
    <Card className="stat-card" size="small" variant="borderless">
      <Statistic
        title={title}
        value={value ?? '—'}
        prefix={<span className="stat-icon">{icon}</span>}
      />
      <div className="stat-foot">
        <span>{footer ?? '\u00a0'}</span>
        {action}
      </div>
    </Card>
  );
}

export default function Dashboard() {
  const navigate = useNavigate();
  const [overview, setOverview] = useState<Overview | null>(null);
  const [projects, setProjects] = useState<ProjectSummary[] | null>(null);
  const [projectsError, setProjectsError] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [updatedAt, setUpdatedAt] = useState<number | null>(null);

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    setProjectsError(null);
    const [overviewResult, projectsResult] = await Promise.allSettled([
      api.overview(),
      api.projects(),
    ]);

    if (overviewResult.status === 'fulfilled') {
      setOverview(overviewResult.value);
      setUpdatedAt(Date.now());
    } else {
      setError(getErrorMessage(overviewResult.reason));
    }

    if (projectsResult.status === 'fulfilled') {
      setProjects(projectsResult.value);
    } else {
      setProjectsError(getErrorMessage(projectsResult.reason));
    }
    setLoading(false);
  }, []);

  useEffect(() => {
    void load();
  }, [load]);

  const statusEntries = useMemo(() => {
    if (!overview) return [];
    const known = MEMORY_STATUSES.map((status) => ({
      status,
      count: overview.memoryByStatus[status],
    }));
    const extras = Object.entries(overview.memoryByStatus)
      .filter(([status]) => !(MEMORY_STATUSES as readonly string[]).includes(status))
      .map(([status, count]) => ({ status, count }));
    return [...known, ...extras].filter(
      (entry): entry is { status: string; count: number } => entry.count !== undefined,
    );
  }, [overview]);

  const statusCountTotal = statusEntries.reduce((sum, entry) => sum + entry.count, 0);
  const projectCount =
    projects !== null
      ? projects.length
      : overview && Object.keys(overview.memoryByProject).length
        ? Object.keys(overview.memoryByProject).length
        : undefined;

  const refreshButton = (
    <Button icon={<ReloadOutlined />} loading={loading} onClick={() => void load()}>
      刷新
    </Button>
  );

  return (
    <div className="page">
      <PageHeader
        title="总览"
        description="AMR 运行健康、记忆治理与记忆同步的实时概览。"
        extra={
          <Space wrap>
            <Typography.Text type="secondary" className="last-updated">
              {updatedAt ? `最后更新 ${formatDateTime(updatedAt)}` : '尚未加载'}
            </Typography.Text>
            {refreshButton}
          </Space>
        }
      />

      {error && overview ? (
        <Alert
          type="error"
          showIcon
          className="page-alert"
          message="刷新总览失败，当前显示上次成功获取的数据"
          description={error}
          action={refreshButton}
        />
      ) : null}

      {!overview && loading ? (
        <Card className="panel-card">
          <Skeleton active paragraph={{ rows: 8 }} />
        </Card>
      ) : !overview ? (
        <Card className="panel-card">
          <Alert
            type="error"
            showIcon
            message="无法加载控制台总览"
            description={error ?? '管理服务未返回数据。'}
            action={
              <Button size="small" icon={<ReloadOutlined />} onClick={() => void load()}>
                重试
              </Button>
            }
          />
        </Card>
      ) : (
        <>
          {overview.backup ? (
            <Alert
              className="page-alert"
              showIcon
              type={overview.backup.state === 'ok' ? 'success' : 'warning'}
              message={
                <Space wrap>
                  <strong>{overview.backup.state === 'ok' ? '自动备份已校验'
                    : overview.backup.state === 'failed' ? '自动备份失败，请检查备份服务'
                    : overview.backup.state === 'overdue' ? '自动备份已逾期'
                    : '尚未确认自动备份，请检查备份服务'}</strong>
                  {overview.backup.lastSuccess ? (
                    <span>最近成功于 {formatDateTime(overview.backup.lastSuccess)} · {overview.backup.memories} 条记忆 · {overview.backup.collections} 个集合</span>
                  ) : null}
                </Space>
              }
            />
          ) : null}
          {overview.degraded.length ? (
            <Alert
              type="warning"
              showIcon
              className="page-alert"
              message="部分组件处于降级状态"
              description={
                <Space wrap size={[6, 6]}>
                  {overview.degraded.map((item) => (
                    <Tag color="orange" key={item}>
                      {item}
                    </Tag>
                  ))}
                  <span>对应数据可能不完整，请检查 daemon 日志与依赖服务。</span>
                </Space>
              }
            />
          ) : null}

          <Row gutter={[16, 16]} className="dashboard-section">
            <Col xs={24} md={8}>
              <HealthCard
                title="SQLite"
                icon={<DatabaseOutlined />}
                tag={<HealthTag ok={overview.sqlite?.ok} />}
                detail={
                  overview.sqlite?.error ||
                  [overview.sqlite?.path, formatBytes(overview.sqlite?.sizeBytes)]
                    .filter((part) => part && part !== '—')
                    .join(' · ') ||
                  '—'
                }
                hint="单写者存储"
              />
            </Col>
            <Col xs={24} md={8}>
              <HealthCard
                title="Qdrant"
                icon={<CloudServerOutlined />}
                tag={<HealthTag ok={overview.qdrant?.ok} />}
                detail={overview.qdrant?.error || overview.qdrant?.url || '—'}
                hint="向量索引存储"
              />
            </Col>
            <Col xs={24} md={8}>
              <HealthCard
                title="嵌入模型"
                icon={<RobotOutlined />}
                tag={<ModelStateTag state={overview.model?.state} ok={overview.model?.ok} />}
                detail={
                  overview.model?.error ||
                  [overview.model?.name, overview.model?.device].filter(Boolean).join(' · ') ||
                  '—'
                }
                hint="BGE-M3 推理服务"
              />
            </Col>
          </Row>

          <Row gutter={[16, 16]} className="dashboard-section">
            <Col xs={12} lg={6}>
              <StatCard
                title="记忆总数"
                value={overview.memoryTotal}
                icon={<DatabaseOutlined />}
                footer={
                  overview.memoryByStatus.ACTIVE !== undefined
                    ? `生效 ${overview.memoryByStatus.ACTIVE} 条`
                    : '状态分布未知'
                }
                action={
                  <Button
                    type="link"
                    size="small"
                    onClick={() => navigate('/memories')}
                  >
                    查看
                  </Button>
                }
              />
            </Col>
            <Col xs={12} lg={6}>
              <StatCard
                title="项目数"
                value={projectCount}
                icon={<FolderOpenOutlined />}
                footer={projectsError ? '项目列表加载失败' : '来自 memories / sessions'}
                action={
                  <Button type="link" size="small" onClick={() => navigate('/memories')}>
                    筛选
                  </Button>
                }
              />
            </Col>
            <Col xs={12} lg={6}>
              <StatCard
                title="待审候选"
                value={overview.candidatesPending}
                icon={<FileSearchOutlined />}
                footer="需要人工裁决"
                action={
                  <Button
                    type="link"
                    size="small"
                    onClick={() => navigate('/candidates')}
                  >
                    去审核
                  </Button>
                }
              />
            </Col>
            <Col xs={12} lg={6}>
              <StatCard
                title="会话数"
                value={overview.sessionCount}
                icon={<TeamOutlined />}
                footer={
                  overview.messageCount !== undefined
                    ? `消息 ${overview.messageCount} 条`
                    : '消息数未知'
                }
                action={
                  <Button type="link" size="small" onClick={() => navigate('/sessions')}>
                    查看
                  </Button>
                }
              />
            </Col>
          </Row>

          <Row gutter={[16, 16]} className="dashboard-section">
            <Col xs={24} xl={15}>
              <Card
                className="panel-card"
                title="记忆状态分布"
                extra={
                  <Button
                    type="link"
                    size="small"
                    onClick={() => navigate('/memories')}
                  >
                    查看记忆 <ArrowRightOutlined />
                  </Button>
                }
              >
                <div className="distribution-head">
                  <Statistic value={overview.memoryTotal ?? '—'} title="记忆总数" />
                  <Typography.Text type="secondary">
                    按 status 字段统计，点击状态可跳转到筛选后的记忆列表。
                  </Typography.Text>
                </div>
                {statusEntries.length ? (
                  <>
                    <div className="status-bar" aria-hidden>
                      {statusEntries.map((entry) =>
                        entry.count > 0 && statusCountTotal > 0 ? (
                          <Tooltip
                            key={entry.status}
                            title={`${statusLabel(entry.status)}：${entry.count} 条`}
                          >
                            <span
                              className="status-bar-segment"
                              style={{
                                width: `${(entry.count / statusCountTotal) * 100}%`,
                                backgroundColor: statusColor(entry.status),
                              }}
                            />
                          </Tooltip>
                        ) : null,
                      )}
                    </div>
                    <div className="status-legend">
                      {statusEntries.map((entry) => (
                        <button
                          type="button"
                          key={entry.status}
                          className="status-legend-item"
                          onClick={() => navigate(`/memories?status=${encodeURIComponent(entry.status)}`)}
                        >
                          <span
                            className="status-dot"
                            style={{ backgroundColor: statusColor(entry.status) }}
                          />
                          <span className="status-legend-label">{statusLabel(entry.status)}</span>
                          <span className="status-legend-count">{entry.count}</span>
                          <span className="status-legend-percent">
                            {statusCountTotal > 0
                              ? formatPercent(entry.count / statusCountTotal, 0)
                              : '—'}
                          </span>
                        </button>
                      ))}
                    </div>
                  </>
                ) : (
                  <Empty
                    image={Empty.PRESENTED_IMAGE_SIMPLE}
                    description="接口未返回记忆状态分布"
                  />
                )}
              </Card>
            </Col>
            <Col xs={24} xl={9}>
              <Card className="panel-card" title="运行信息">
                <Descriptions
                  size="small"
                  column={1}
                  items={[
                    {
                      key: 'version',
                      label: '版本',
                      children: overview.version ?? '—',
                    },
                    {
                      key: 'uptime',
                      label: '运行时长',
                      children:
                        overview.uptimeSeconds !== undefined ? (
                          formatDuration(overview.uptimeSeconds)
                        ) : (
                          <Tooltip title="当前接口未提供守护进程运行时长">
                            <span className="muted">—</span>
                          </Tooltip>
                        ),
                    },
                    {
                      key: 'generated',
                      label: '采集时间',
                      children: formatDateTime(overview.generatedAt ?? updatedAt ?? undefined),
                    },
                    {
                      key: 'model',
                      label: '模型',
                      children: (
                        <Space wrap size={[6, 6]}>
                          <ModelStateTag
                            state={overview.model?.state}
                            ok={overview.model?.ok}
                          />
                          <span>{overview.model?.name ?? '—'}</span>
                          {overview.model?.device ? <Tag>{overview.model.device}</Tag> : null}
                        </Space>
                      ),
                    },
                    {
                      key: 'db_size',
                      label: '数据库大小',
                      children: formatBytes(overview.dbSizeBytes ?? overview.sqlite?.sizeBytes),
                    },
                    {
                      key: 'degraded',
                      label: '降级组件',
                      children: overview.degraded.length ? (
                        <Space wrap size={[4, 4]}>
                          {overview.degraded.map((item) => (
                            <Tag color="orange" key={item}>
                              {item}
                            </Tag>
                          ))}
                        </Space>
                      ) : (
                        '无'
                      ),
                    },
                  ]}
                />
              </Card>
            </Col>
          </Row>

          <Row gutter={[16, 16]} className="dashboard-section">
            <Col xs={24} xl={14}>
              <Card
                className="panel-card"
                title="记忆同步"
                extra={
                  <Button type="link" size="small" onClick={() => navigate('/outbox')}>
                    查看同步 <ArrowRightOutlined />
                  </Button>
                }
              >
                <Row gutter={[16, 16]}>
                  <Col xs={8}>
                    <Statistic title="等待同步" value={overview.outbox.pending ?? '—'} />
                  </Col>
                  <Col xs={8}>
                    <Statistic
                      title="同步失败"
                      value={overview.outbox.deadLetter ?? '—'}
                      valueStyle={
                        overview.outbox.deadLetter
                          ? { color: '#dc2626' }
                          : undefined
                      }
                    />
                  </Col>
                  <Col xs={8}>
                    <Statistic title="同步任务" value={overview.outbox.total ?? '—'} />
                  </Col>
                </Row>
                <div className="outbox-foot">
                  <span>
                    最长等待：
                    {overview.outbox.oldestPendingAgeSeconds !== undefined
                      ? formatDuration(overview.outbox.oldestPendingAgeSeconds)
                      : overview.outbox.oldestPendingAt !== undefined
                        ? formatDuration(
                            Math.max(0, Date.now() / 1000 - overview.outbox.oldestPendingAt),
                          )
                        : '—'}
                  </span>
                  <span>
                    已同步 {overview.outbox.done ?? '—'} · 共{' '}
                    {Object.keys(overview.outbox.counts).length || '—'} 种状态
                  </span>
                </div>
                <Typography.Text type="secondary" className="field-hint">
                  记忆先写 SQLite，后台同步到 Qdrant 供语义检索；失败不丢记忆，可重新同步。
                </Typography.Text>
                {overview.outbox.deadLetter ? (
                  <Alert
                    type="error"
                    showIcon
                    className="dashboard-inline-alert"
                    message={`存在 ${overview.outbox.deadLetter} 条同步失败记录`}
                    description="记忆不会丢失，但语义检索结果可能暂时落后；请重新同步。"
                    action={
                      <Button
                        size="small"
                        danger
                        onClick={() => navigate('/outbox')}
                      >
                        处理
                      </Button>
                    }
                  />
                ) : null}
              </Card>
            </Col>
            <Col xs={24} xl={10}>
              <Card
                className="panel-card"
                title="项目"
                extra={<Tag>{projectCount ?? '—'} 个</Tag>}
              >
                {projectsError ? (
                  <Alert
                    type="warning"
                    showIcon
                    message="项目列表加载失败"
                    description={projectsError}
                  />
                ) : projects === null ? (
                  <Skeleton active paragraph={{ rows: 3 }} title={false} />
                ) : projects.length ? (
                  <div className="project-list">
                    {projects.slice(0, 12).map((project) => {
                      const count = overview.memoryByProject[project.projectId];
                      return (
                        <button
                          type="button"
                          className="project-pill"
                          key={project.projectId}
                          onClick={() =>
                            navigate(`/memories?project_id=${encodeURIComponent(project.projectId)}`)
                          }
                        >
                          <span className="project-pill-name">{project.projectId}</span>
                          {count !== undefined ? (
                            <span className="project-pill-count">{count}</span>
                          ) : null}
                        </button>
                      );
                    })}
                  </div>
                ) : (
                  <Empty
                    image={Empty.PRESENTED_IMAGE_SIMPLE}
                    description="暂无项目"
                  />
                )}
                {projects && projects.length > 12 ? (
                  <Typography.Text type="secondary" className="project-more">
                    以及另外 {projects.length - 12} 个项目
                  </Typography.Text>
                ) : null}
              </Card>
            </Col>
          </Row>
        </>
      )}
    </div>
  );
}
