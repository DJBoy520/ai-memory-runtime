import { ReloadOutlined, SearchOutlined } from '@ant-design/icons';
import {
  Alert,
  Button,
  Card,
  Descriptions,
  Drawer,
  Empty,
  Grid,
  Input,
  List,
  Select,
  Skeleton,
  Space,
  Table,
  Tabs,
  Tag,
  Typography,
} from 'antd';
import type { ColumnsType } from 'antd/es/table';
import { useCallback, useEffect, useState } from 'react';
import { api, getErrorMessage } from '../api';
import JsonBlock from '../components/JsonBlock';
import PageHeader from '../components/PageHeader';
import { RoleTag, SessionStatusTag } from '../components/StatusTag';
import type {
  Paged,
  ProjectSummary,
  SessionDetail,
  SessionMessage,
  SessionSummary,
} from '../types';
import { formatDateTime } from '../utils';

export default function Sessions() {
  const screens = Grid.useBreakpoint();
  const [projects, setProjects] = useState<ProjectSummary[]>([]);
  const [projectError, setProjectError] = useState<string | null>(null);
  const [projectId, setProjectId] = useState<string | undefined>();
  const [agentInput, setAgentInput] = useState('');
  const [agent, setAgent] = useState('');
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(20);
  const [data, setData] = useState<Paged<SessionSummary> | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [detail, setDetail] = useState<SessionDetail | null>(null);
  const [detailLoading, setDetailLoading] = useState(false);
  const [detailError, setDetailError] = useState<string | null>(null);
  const [detailTab, setDetailTab] = useState('messages');

  useEffect(() => {
    let cancelled = false;
    api
      .projects()
      .then((list) => {
        if (!cancelled) setProjects(list);
      })
      .catch((err) => {
        if (!cancelled) setProjectError(getErrorMessage(err));
      });
    return () => {
      cancelled = true;
    };
  }, []);

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      setData(
        await api.sessions({
          project_id: projectId,
          agent: agent || undefined,
          limit: pageSize,
          offset: (page - 1) * pageSize,
        }),
      );
    } catch (err) {
      setData(null);
      setError(getErrorMessage(err));
    } finally {
      setLoading(false);
    }
  }, [projectId, agent, page, pageSize]);

  useEffect(() => {
    void load();
  }, [load]);

  const loadDetail = useCallback(async (sessionId: string) => {
    setDetailLoading(true);
    setDetailError(null);
    try {
      setDetail(await api.session(sessionId));
    } catch (err) {
      setDetail(null);
      setDetailError(getErrorMessage(err));
    } finally {
      setDetailLoading(false);
    }
  }, []);

  useEffect(() => {
    if (selectedId) {
      setDetailTab('messages');
      void loadDetail(selectedId);
    } else {
      setDetail(null);
      setDetailError(null);
    }
  }, [selectedId, loadDetail]);

  const applyAgent = () => {
    setAgent(agentInput.trim());
    setPage(1);
  };

  const totalForPagination = data
    ? data.totalKnown
      ? data.total
      : (page - 1) * pageSize + data.items.length + (data.items.length >= pageSize ? 1 : 0)
    : undefined;

  const columns: ColumnsType<SessionSummary> = [
    {
      title: '会话 ID',
      dataIndex: 'session_id',
      width: 230,
      ellipsis: true,
      render: (value: string) => (
        <Typography.Text code copyable={{ text: value }} className="mono-sm">
          {value}
        </Typography.Text>
      ),
    },
    {
      title: 'Agent',
      dataIndex: 'agent_id',
      width: 130,
      ellipsis: true,
      render: (value: string | undefined) => value || '—',
    },
    {
      title: '项目',
      dataIndex: 'project_id',
      width: 130,
      ellipsis: true,
      render: (value: string | undefined) =>
        value ? <Tag className="mono-tag">{value}</Tag> : '—',
    },
    {
      title: '状态',
      dataIndex: 'status',
      width: 100,
      render: (value: string | undefined) => <SessionStatusTag status={value} />,
    },
    {
      title: '消息数',
      dataIndex: 'message_count',
      width: 90,
      render: (value: number | undefined) => (value === undefined ? '—' : value),
    },
    {
      title: '开始时间',
      dataIndex: 'started_at',
      width: 174,
      render: (value: number | undefined) => <span className="mono-sm">{formatDateTime(value)}</span>,
    },
    {
      title: '结束时间',
      dataIndex: 'ended_at',
      width: 174,
      render: (value: number | null | undefined) => <span className="mono-sm">{formatDateTime(value)}</span>,
    },
    {
      title: '操作',
      key: 'actions',
      width: 82,
      fixed: 'right',
      render: (_value, record) => (
        <Button
          type="link"
          size="small"
          onClick={(event) => {
            event.stopPropagation();
            setSelectedId(record.session_id);
          }}
        >
          查看
        </Button>
      ),
    },
  ];

  return (
    <div className="page">
      <PageHeader
        title="会话"
        description="只读查看原始会话、消息流水与跨 Agent 交接检查点。"
        extra={
          <Button icon={<ReloadOutlined />} loading={loading} onClick={() => void load()}>
            刷新
          </Button>
        }
      />

      <Card className="filter-card" size="small">
        <div className="filter-bar">
          <Select
            className="filter-project"
            allowClear
            showSearch
            placeholder="全部项目"
            value={projectId}
            loading={!projects.length && !projectError}
            options={projects.map((project) => ({
              value: project.projectId,
              label: project.projectId,
            }))}
            filterOption={(input, option) =>
              String(option?.label ?? '').toLowerCase().includes(input.toLowerCase())
            }
            onChange={(value: string | undefined) => {
              setProjectId(value);
              setPage(1);
            }}
          />
          <Input
            className="filter-search"
            allowClear
            placeholder="按 Agent ID 过滤"
            value={agentInput}
            onChange={(event) => {
              setAgentInput(event.target.value);
              if (!event.target.value) {
                setAgent('');
                setPage(1);
              }
            }}
            onPressEnter={applyAgent}
          />
          <Button type="primary" icon={<SearchOutlined />} onClick={applyAgent}>
            查询
          </Button>
          <Tag>只读</Tag>
        </div>
        {projectError ? (
          <Typography.Text type="danger" className="filter-hint">
            项目列表加载失败：{projectError}
          </Typography.Text>
        ) : null}
      </Card>

      {error ? (
        <Alert
          type="error"
          showIcon
          className="page-alert"
          message="加载会话列表失败"
          description={error}
          action={
            <Button size="small" onClick={() => void load()}>
              重试
            </Button>
          }
        />
      ) : null}

      <Card
        className="panel-card table-card"
        title="会话列表"
        extra={
          <Typography.Text type="secondary">
            {data?.totalKnown ? `共 ${data.total} 个会话` : '总数未知'}
          </Typography.Text>
        }
      >
        <Table<SessionSummary>
          rowKey={(record) => record.session_id}
          size="middle"
          loading={loading}
          columns={columns}
          dataSource={data?.items ?? []}
          scroll={{ x: 1120 }}
          rowClassName="clickable-row"
          locale={{ emptyText: error ? '加载失败' : '暂无会话' }}
          onRow={(record) => ({
            onClick: () => setSelectedId(record.session_id),
          })}
          pagination={{
            current: page,
            pageSize,
            total: totalForPagination,
            showSizeChanger: true,
            pageSizeOptions: [10, 20, 50, 100],
            showTotal: (total, range) =>
              data?.totalKnown
                ? `第 ${range[0]}-${range[1]} 条，共 ${total} 个会话`
                : `第 ${range[0]}-${range[1]} 条（总数未知）`,
            onChange: (nextPage, nextPageSize) => {
              if (nextPageSize !== pageSize) {
                setPageSize(nextPageSize);
                setPage(1);
                return;
              }
              setPage(nextPage);
            },
          }}
        />
      </Card>

      <Drawer
        title="会话详情"
        open={selectedId !== null}
        width={screens.md ? 960 : '100%'}
        onClose={() => setSelectedId(null)}
        className="detail-drawer"
      >
        {detailLoading && !detail ? (
          <Skeleton active paragraph={{ rows: 10 }} />
        ) : detailError ? (
          <Alert
            type="error"
            showIcon
            message="加载会话详情失败"
            description={detailError}
            action={
              <Button
                size="small"
                onClick={() => {
                  if (selectedId) void loadDetail(selectedId);
                }}
              >
                重试
              </Button>
            }
          />
        ) : detail ? (
          <div className="detail-body">
            <Alert
              type="info"
              showIcon
              className="detail-alert"
              message="只读视图"
              description="会话与消息为原始证据，控制台不提供修改或删除入口。"
            />
            <Descriptions
              size="small"
              bordered
              column={{ xs: 1, sm: 1, md: 2 }}
              className="detail-descriptions"
              items={[
                {
                  key: 'session_id',
                  label: '会话 ID',
                  children: (
                    <Typography.Text code copyable={{ text: detail.session.session_id }} className="mono-sm">
                      {detail.session.session_id}
                    </Typography.Text>
                  ),
                },
                {
                  key: 'agent',
                  label: 'Agent',
                  children: detail.session.agent_id ?? '—',
                },
                {
                  key: 'project',
                  label: '项目',
                  children: detail.session.project_id ?? '—',
                },
                {
                  key: 'status',
                  label: '状态',
                  children: <SessionStatusTag status={detail.session.status} />,
                },
                {
                  key: 'started',
                  label: '开始时间',
                  children: formatDateTime(detail.session.started_at),
                },
                {
                  key: 'ended',
                  label: '结束时间',
                  children: formatDateTime(detail.session.ended_at),
                },
                {
                  key: 'message_count',
                  label: '消息数',
                  children: detail.messageCount ?? detail.messages.length,
                },
                {
                  key: 'checkpoints',
                  label: '检查点',
                  children: detail.checkpoints.length,
                },
              ]}
            />

            {detail.messagesTruncated ? (
              <Alert
                type="warning"
                showIcon
                className="detail-alert"
                message="消息已截断"
                description="接口最多返回前 500 条消息；完整原文请通过数据库备份或原始日志查看。"
              />
            ) : null}

            <Tabs
              activeKey={detailTab}
              onChange={setDetailTab}
              className="detail-tabs"
              items={[
                {
                  key: 'messages',
                  label: `消息 (${detail.messages.length})`,
                  children: detail.messages.length ? (
                    <List<SessionMessage>
                      dataSource={detail.messages}
                      rowKey={(item) => `${item.message_id}-${item.sequence ?? ''}`}
                      pagination={
                        detail.messages.length > 50
                          ? { pageSize: 50, size: 'small', showSizeChanger: false }
                          : false
                      }
                      renderItem={(item) => (
                        <List.Item className="message-item">
                          <div className="message-head">
                            <Space wrap size={[6, 6]}>
                              <RoleTag role={item.role} />
                              <Typography.Text code className="mono-sm">
                                {item.message_id}
                              </Typography.Text>
                              {item.sequence !== undefined ? (
                                <Tag>seq {item.sequence}</Tag>
                              ) : null}
                              <Typography.Text type="secondary" className="mono-sm">
                                {formatDateTime(item.timestamp)}
                              </Typography.Text>
                            </Space>
                          </div>
                          <pre className="message-pre">{item.content || '—'}</pre>
                        </List.Item>
                      )}
                    />
                  ) : (
                    <Empty description="该会话暂无消息" />
                  ),
                },
                {
                  key: 'checkpoints',
                  label: `交接检查点 (${detail.checkpoints.length})`,
                  children: detail.checkpoints.length ? (
                    <div className="checkpoint-list">
                      {detail.checkpoints.map((checkpoint, index) => (
                        <div
                          className="checkpoint-card"
                          key={checkpoint.checkpoint_id ?? `checkpoint-${index}`}
                        >
                          <div className="checkpoint-head">
                            <Space wrap>
                              <Typography.Text strong>
                                {checkpoint.checkpoint_id ?? `检查点 ${index + 1}`}
                              </Typography.Text>
                              {checkpoint.agent_id ? <Tag>{checkpoint.agent_id}</Tag> : null}
                              {checkpoint.project_id ? <Tag>{checkpoint.project_id}</Tag> : null}
                            </Space>
                            <Typography.Text type="secondary" className="mono-sm">
                              {formatDateTime(checkpoint.created_at)}
                            </Typography.Text>
                          </div>
                          <div className="checkpoint-sections">
                            <div>
                              <div className="checkpoint-label">已完成</div>
                              {checkpoint.completed.length ? (
                                <ul>
                                  {checkpoint.completed.map((item, itemIndex) => (
                                    <li key={`${index}-completed-${itemIndex}`}>{item}</li>
                                  ))}
                                </ul>
                              ) : (
                                <span className="muted">—</span>
                              )}
                            </div>
                            <div>
                              <div className="checkpoint-label">进行中</div>
                              {checkpoint.in_progress.length ? (
                                <ul>
                                  {checkpoint.in_progress.map((item, itemIndex) => (
                                    <li key={`${index}-progress-${itemIndex}`}>{item}</li>
                                  ))}
                                </ul>
                              ) : (
                                <span className="muted">—</span>
                              )}
                            </div>
                            <div>
                              <div className="checkpoint-label">下一步</div>
                              {checkpoint.next_steps.length ? (
                                <ul>
                                  {checkpoint.next_steps.map((item, itemIndex) => (
                                    <li key={`${index}-next-${itemIndex}`}>{item}</li>
                                  ))}
                                </ul>
                              ) : (
                                <span className="muted">—</span>
                              )}
                            </div>
                          </div>
                          {checkpoint.context ? (
                            <>
                              <div className="checkpoint-label">上下文</div>
                              <JsonBlock value={checkpoint.context} maxHeight={220} />
                            </>
                          ) : null}
                        </div>
                      ))}
                    </div>
                  ) : (
                    <Empty description="该会话没有交接检查点" />
                  ),
                },
              ]}
            />
          </div>
        ) : (
          <Empty description="未找到会话" />
        )}
      </Drawer>
    </div>
  );
}
