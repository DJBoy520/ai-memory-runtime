import {
  ReloadOutlined,
  RollbackOutlined,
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
      title: '目标集合',
      dataIndex: 'target_collection',
      width: 150,
      ellipsis: true,
      render: (value: string | undefined) => value || '—',
    },
    {
      title: '投影版本',
      dataIndex: 'projection_revision',
      width: 96,
      render: (value: number | undefined) =>
        value === undefined ? '—' : <span className="mono-sm">r{value}</span>,
    },
    {
      title: '重试',
      dataIndex: 'retry_count',
      width: 82,
      render: (value: number | undefined) =>
        value === undefined ? '—' : <Tag color={value > 0 ? 'orange' : 'default'}>{value} 次</Tag>,
    },
    {
      title: '最后错误',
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
      title: '死信时间',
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
          重放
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
        title="投影队列"
        description="查看 SQLite 到 Qdrant 的异步投影状态，检查并重放死信任务。"
        extra={
          <Space wrap>
            {summaryLoading ? null : (
              <Typography.Text type="secondary">
                {summary ? `待处理 ${summary.pending ?? '—'} · 死信 ${summary.deadLetter ?? '—'}` : '—'}
              </Typography.Text>
            )}
            {replayButton}
          </Space>
        }
      />

      {summaryError ? (
        <Alert
          type="error"
          showIcon
          className="page-alert"
          message="加载投影汇总失败"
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
              title="待处理"
              value={summary?.pending}
              footer={summary ? '等待消费者投影' : '接口未返回'}
            />
          </Col>
          <Col xs={12} lg={6}>
            <MetricCard
              title="已完成"
              value={summary?.done}
              footer={summary ? '成功写入向量库' : '接口未返回'}
            />
          </Col>
          <Col xs={12} lg={6}>
            <MetricCard
              title="死信"
              value={summary?.deadLetter}
              danger={Boolean(summary?.deadLetter)}
              footer={
                summary?.deadLetter ? (
                  <span className="error-text">需要人工检查并重放</span>
                ) : (
                  '暂无死信'
                )
              }
            />
          </Col>
          <Col xs={12} lg={6}>
            <MetricCard
              title="最老待处理"
              value={oldestAge !== undefined ? formatDuration(oldestAge) : undefined}
              footer={
                summary?.oldestPendingAt
                  ? `最早入队 ${formatDateTime(summary.oldestPendingAt)}`
                  : '无待处理任务'
              }
            />
          </Col>
        </Row>
      )}

      {summary ? (
        <Card className="panel-card outbox-totals" size="small">
          <Space wrap split={<span className="footer-dot">·</span>}>
            <span>总任务 {summary.total ?? '—'}</span>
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
        title="死信任务"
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
              icon={<RollbackOutlined />}
              disabled={!selectedIds.length}
              onClick={() => openReplay(selectedIds)}
            >
              重放选中{selectedIds.length ? `（${selectedIds.length}）` : ''}
            </Button>
            <Button
              size="small"
              danger
              disabled={!hasDeadLetters}
              onClick={() => openReplay(null)}
            >
              重放全部
            </Button>
          </Space>
        }
      >
        {deadError ? (
          <Alert
            type="error"
            showIcon
            className="page-alert"
            message="加载死信列表失败"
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
            description={`当前加载 ${deadLetters.items.length} 条，可能还有更多死信。可先重放已加载的任务后刷新。`}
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
                description="没有死信任务，投影队列健康"
              />
            ),
          }}
          expandable={{
            expandedRowRender: (record) => (
              <div>
                <div className="subsection-title">
                  <Typography.Text strong>完整错误</Typography.Text>
                </div>
                <pre className="content-pre error-pre">{record.last_error || '—'}</pre>
                <div className="subsection-title">
                  <Typography.Text strong>原始任务</Typography.Text>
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
        title={replayIds === null ? '重放全部死信任务' : '重放选中的死信任务'}
        description={
          replayIds === null
            ? '所有死信任务将被重置为待处理并重新进入投影队列，由消费者重新写入 Qdrant。'
            : `${replayIds.length} 条死信任务将被重置为待处理并重新进入投影队列。`
        }
        warning="重放不会删除任务；若根因未修复，任务可能再次失败并回到死信状态。"
        okText={replayIds === null ? '确认重放全部' : '确认重放'}
        danger
        onConfirm={async () => {
          const result = await api.replayOutbox(replayIds === null ? undefined : replayIds);
          const count = result.replayed_count;
          void message.success(
            count !== undefined
              ? `已重放 ${count} 条投影任务`
              : replayIds === null
                ? '已提交全部死信重放'
                : `已提交 ${replayIds.length} 条任务重放`,
          );
          setSelectedKeys([]);
          await Promise.all([loadSummary(), loadDeadLetters()]);
        }}
      />
    </div>
  );
}
