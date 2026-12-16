import {
  ReloadOutlined,
  SyncOutlined,
} from '@ant-design/icons';
import {
  Alert,
  App,
  Button,
  Card,
  Col,
  Empty,
  Row,
  Select,
  Skeleton,
  Space,
  Statistic,
  Table,
  Tag,
  Tooltip,
  Typography,
} from 'antd';
import type { ColumnsType } from 'antd/es/table';
import { useCallback, useEffect, useState, type Key, type ReactNode } from 'react';
import { api, getErrorMessage } from '../api';
import ConfirmAction from '../components/ConfirmAction';
import PageHeader from '../components/PageHeader';
import { OutboxStatusTag } from '../components/StatusTag';
import type { DeadLetter, OutboxSummary, Paged } from '../types';
import { formatDateTime, formatDuration, truncate } from '../utils';

interface MetricCardProps {
  title: string;
  value: number | string | undefined;
  footer?: ReactNode;
  danger?: boolean;
  icon?: ReactNode;
}

function MetricCard({ title, value, footer, danger, icon }: MetricCardProps) {
  return (
    <Card className="stat-card" size="small" variant="borderless">
      <Statistic
        title={title}
        value={value ?? '—'}
        prefix={icon ? <span className="stat-icon">{icon}</span> : undefined}
        valueStyle={danger ? { color: '#dc2626' } : undefined}
      />
      <div className="stat-foot">{footer ?? '\u00a0'}</div>
    </Card>
  );
}

export default function Outbox() {
  const { message } = App.useApp();
  const [summary, setSummary] = useState<OutboxSummary | null>(null);
  const [summaryLoading, setSummaryLoading] = useState(true);
  const [summaryError, setSummaryError] = useState<string | null>(null);
  const [deadLetters, setDeadLetters] = useState<Paged<DeadLetter> | null>(null);
  const [deadLoading, setDeadLoading] = useState(true);
  const [deadError, setDeadError] = useState<string | null>(null);
  const [limit, setLimit] = useState(100);
  const [selectedKeys, setSelectedKeys] = useState<Key[]>([]);
  const [replayOpen, setReplayOpen] = useState(false);
  const [replayIds, setReplayIds] = useState<number[] | null>(null);

  const loadSummary = useCallback(async () => {
    setSummaryLoading(true);
    setSummaryError(null);
    try {
      setSummary(await api.outbox());
    } catch (err) {
      setSummaryError(getErrorMessage(err));
    } finally {
      setSummaryLoading(false);
    }
  }, []);

  const loadDeadLetters = useCallback(async () => {
    setDeadLoading(true);
    setDeadError(null);
    try {
      setDeadLetters(await api.deadLetters(limit));
    } catch (err) {
      setDeadError(getErrorMessage(err));
    } finally {
      setDeadLoading(false);
    }
  }, [limit]);

  useEffect(() => {
    void loadSummary();
  }, [loadSummary]);

  useEffect(() => {
    void loadDeadLetters();
  }, [loadDeadLetters]);

  const refreshAll = () => {
    void loadSummary();
    void loadDeadLetters();
  };

  const openReplay = (ids: number[] | null) => {
    setReplayIds(ids);
    setReplayOpen(true);
  };

  const replayButton = (
    <Button icon={<ReloadOutlined />} loading={summaryLoading || deadLoading} onClick={refreshAll}>
      刷新
    </Button>
  );

  const oldestAge =
    summary?.oldestPendingAgeSeconds ??
    (summary?.oldestPendingAt !== undefined
      ? Math.max(0, Date.now() / 1000 - summary.oldestPendingAt)
      : undefined);

  const deadColumns: ColumnsType<DeadLetter> = [
    {
      title: '任务 ID',
      dataIndex: 'id',
      width: 88,
      render: (value: number) => <span className="mono-sm">#{value}</span>,
    },
    {
      title: '记忆 ID',
      dataIndex: 'memory_id',
      width: 220,
      render: (value: string | undefined) =>
        value ? (
          <Typography.Text code copyable={{ text: value }} className="mono-sm">
            {value}
          </Typography.Text>
        ) : (
          '—'
        ),
    },
    {
      title: '目标索引库',
      dataIndex: 'target_collection',
      width: 150,
      ellipsis: true,
      render: (value: string | undefined) => value || '—',
    },
    {
      title: '记忆版本',
      dataIndex: 'projection_revision',
      width: 96,
      render: (value: number | undefined) =>
        value === undefined ? '—' : <span className="mono-sm">v{value}</span>,
    },
    {
      title: '重试次数',
      dataIndex: 'retry_count',
      width: 82,
      render: (value: number | undefined) =>
        value === undefined ? '—' : <Tag color={value > 0 ? 'orange' : 'default'}>{value} 次</Tag>,
    },
    {
      title: '失败原因',
      dataIndex: 'last_error',
      ellipsis: true,
      render: (value: string | null | undefined) =>
        value ? (
          <Tooltip title={value}>
            <span className="error-text">{truncate(value, 110)}</span>
          </Tooltip>
        ) : (
          '—'
        ),
    },
    {
      title: '失败时间',
      dataIndex: 'dead_letter_at',
      width: 174,
      render: (value: number | undefined) => <span className="mono-sm">{formatDateTime(value)}</span>,
    },
    {
      title: '操作',
      key: 'actions',
      width: 86,
      fixed: 'right',
      render: (_value, record) => (
        <Button type="link" size="small" onClick={() => openReplay([record.id])}>
          重新同步
        </Button>
      ),
    },
  ];

  const selectedIds = selectedKeys
    .map((key) => Number(key))
    .filter((value) => Number.isInteger(value));
  const hasDeadLetters = (deadLetters?.items.length ?? 0) > 0;

  return (
    <div className="page">
      <PageHeader
        title="记忆同步"
        description="查看记忆从 SQLite 同步到 Qdrant 的进度；失败记录可重新同步。"
        extra={
          <Space wrap>
            {summaryLoading ? null : (
              <Typography.Text type="secondary">
                {summary
                  ? `等待同步 ${summary.pending ?? '—'} · 同步失败 ${summary.deadLetter ?? '—'}`
                  : '—'}
              </Typography.Text>
            )}
            {replayButton}
          </Space>
        }
      />

      <Alert
        type="info"
        showIcon
        className="page-alert"
        message="记忆先写 SQLite，后台同步到 Qdrant 供语义检索"
        description="同步失败不会丢失记忆，只会暂时缺少向量检索结果；修复根因后可在这里重新同步。"
      />

      {summaryError ? (
        <Alert
          type="error"
          showIcon
          className="page-alert"
          message="加载记忆同步状态失败"
          description={summaryError}
          action={
            <Button size="small" onClick={() => void loadSummary()}>
              重试
            </Button>
          }
        />
      ) : null}

      {!summary && summaryLoading ? (
        <Card className="panel-card">
          <Skeleton active paragraph={{ rows: 3 }} />
        </Card>
      ) : (
        <Row gutter={[16, 16]} className="dashboard-section">
          <Col xs={12} lg={6}>
            <MetricCard
              title="等待同步"
              value={summary?.pending}
              footer={summary ? '等待后台写入索引库' : '接口未返回'}
            />
          </Col>
          <Col xs={12} lg={6}>
            <MetricCard
              title="已同步"
              value={summary?.done}
              footer={summary ? '已写入目标索引库' : '接口未返回'}
            />
          </Col>
          <Col xs={12} lg={6}>
            <MetricCard
              title="同步失败"
              value={summary?.deadLetter}
              danger={Boolean(summary?.deadLetter)}
              footer={
                summary?.deadLetter ? (
                  <span className="error-text">记忆未丢失，可重新同步</span>
                ) : (
                  '暂无失败记录'
                )
              }
            />
          </Col>
          <Col xs={12} lg={6}>
            <MetricCard
              title="最长等待"
              value={oldestAge !== undefined ? formatDuration(oldestAge) : undefined}
              footer={
                summary?.oldestPendingAt
                  ? `最早等待 ${formatDateTime(summary.oldestPendingAt)}`
                  : '无等待任务'
              }
            />
          </Col>
        </Row>
      )}

      {summary ? (
        <Card className="panel-card outbox-totals" size="small">
          <Space wrap split={<span className="footer-dot">·</span>}>
            <span>同步任务 {summary.total ?? '—'}</span>
            <span>
              状态分布：
              {Object.keys(summary.counts).length ? (
                <Space wrap size={[4, 4]} className="inline-tags">
                  {Object.entries(summary.counts).map(([status, count]) => (
                    <span className="outbox-count-item" key={status}>
                      <OutboxStatusTag status={status} />
                      <strong>{count}</strong>
                    </span>
                  ))}
                </Space>
              ) : (
                '—'
              )}
            </span>
          </Space>
        </Card>
      ) : null}

      <Card
        className="panel-card table-card"
        title="同步失败记录"
        extra={
          <Space wrap>
            <Select
              value={limit}
              style={{ width: 132 }}
              options={[
                { value: 50, label: '最近 50 条' },
                { value: 100, label: '最近 100 条' },
              ]}
              onChange={(value: number) => {
                setLimit(value);
                setSelectedKeys([]);
              }}
            />
            <Button size="small" onClick={() => void loadDeadLetters()} loading={deadLoading}>
              刷新
            </Button>
            <Button
              size="small"
              type="primary"
              icon={<SyncOutlined />}
              disabled={!selectedIds.length}
              onClick={() => openReplay(selectedIds)}
            >
              重新同步选中{selectedIds.length ? `（${selectedIds.length}）` : ''}
            </Button>
            <Button
              size="small"
              danger
              disabled={!hasDeadLetters}
              onClick={() => openReplay(null)}
            >
              重新同步全部
            </Button>
          </Space>
        }
      >
        {deadError ? (
          <Alert
            type="error"
            showIcon
            className="page-alert"
            message="加载同步失败记录失败"
            description={deadError}
            action={
              <Button size="small" onClick={() => void loadDeadLetters()}>
                重试
              </Button>
            }
          />
        ) : null}
        {deadLetters && deadLetters.items.length >= limit ? (
          <Alert
            type="warning"
            showIcon
            className="page-alert"
            message="已达到查询上限"
            description={`当前加载 ${deadLetters.items.length} 条，可能还有更多同步失败记录。可先重新同步已加载的任务后刷新。`}
          />
        ) : null}
        <Table<DeadLetter>
          rowKey={(record) => record.id}
          size="middle"
          loading={deadLoading}
          columns={deadColumns}
          dataSource={deadLetters?.items ?? []}
          scroll={{ x: 1120 }}
          rowSelection={{
            selectedRowKeys: selectedKeys,
            onChange: (keys) => setSelectedKeys(keys),
          }}
          locale={{
            emptyText: deadError ? (
              '加载失败'
            ) : (
              <Empty
                image={Empty.PRESENTED_IMAGE_SIMPLE}
                description="没有同步失败记录，记忆同步正常"
              />
            ),
          }}
          expandable={{
            expandedRowRender: (record) => (
              <div>
                <div className="subsection-title">
                  <Typography.Text strong>完整失败原因</Typography.Text>
                </div>
                <pre className="content-pre error-pre">{record.last_error || '—'}</pre>
                <div className="subsection-title">
                  <Typography.Text strong>原始同步任务</Typography.Text>
                </div>
                <pre className="content-pre">{JSON.stringify(record.raw, null, 2)}</pre>
              </div>
            ),
          }}
          pagination={false}
        />
      </Card>

      <ConfirmAction
        open={replayOpen}
        onClose={() => setReplayOpen(false)}
        title={replayIds === null ? '重新同步全部失败记录' : '重新同步选中的失败记录'}
        description={
          replayIds === null
            ? '所有同步失败记录将重新进入等待队列，由后台重新写入 Qdrant 目标索引库。'
            : `${replayIds.length} 条同步失败记录将重新进入等待队列。`
        }
        warning="重新同步不会删除记忆；若根因未修复，任务可能再次失败。"
        okText={replayIds === null ? '确认同步全部' : '确认重新同步'}
        danger
        onConfirm={async () => {
          const result = await api.replayOutbox(replayIds === null ? undefined : replayIds);
          const count = result.replayed_count;
          void message.success(
            count !== undefined
              ? `已重新同步 ${count} 条记忆任务`
              : replayIds === null
                ? '已提交全部同步失败记录的重新同步'
                : `已提交 ${replayIds.length} 条任务重新同步`,
          );
          setSelectedKeys([]);
          await Promise.all([loadSummary(), loadDeadLetters()]);
        }}
      />
    </div>
  );
}
