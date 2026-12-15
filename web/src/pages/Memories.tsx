import {
  ReloadOutlined,
  SearchOutlined,
} from '@ant-design/icons';
import {
  Alert,
  AutoComplete,
  Button,
  Card,
  Input,
  Select,
  Space,
  Table,
  Tag,
  Typography,
} from 'antd';
import type { ColumnsType } from 'antd/es/table';
import { useCallback, useEffect, useMemo, useState } from 'react';
import { useSearchParams } from 'react-router-dom';
import { api, getErrorMessage } from '../api';
import MemoryDrawer from '../components/MemoryDrawer';
import PageHeader from '../components/PageHeader';
import {
  MEMORY_STATUSES,
  MEMORY_STATUS_META,
  MemoryStatusTag,
} from '../components/StatusTag';
import type { MemoryRecord, Paged, ProjectSummary } from '../types';
import { formatDateTime, truncate } from '../utils';

interface Filters {
  q: string;
  projectId?: string;
  type: string;
  status?: string;
}

const KNOWN_TYPES = ['general', 'decision/arch', 'lesson/git', 'preference', 'fact'];

function parseInitialFilters(searchParams: URLSearchParams): Filters {
  const rawStatus = searchParams.get('status')?.toUpperCase();
  const status =
    rawStatus && (MEMORY_STATUSES as readonly string[]).includes(rawStatus)
      ? rawStatus
      : undefined;
  return {
    q: searchParams.get('q') ?? '',
    projectId: searchParams.get('project_id') ?? undefined,
    type: searchParams.get('type') ?? '',
    status,
  };
}

export default function Memories() {
  const [searchParams, setSearchParams] = useSearchParams();
  const initial = useMemo(() => parseInitialFilters(searchParams), [searchParams]);
  const [filters, setFilters] = useState<Filters>(initial);
  const [qInput, setQInput] = useState(initial.q);
  const [typeInput, setTypeInput] = useState(initial.type);
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(20);
  const [data, setData] = useState<Paged<MemoryRecord> | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [projects, setProjects] = useState<ProjectSummary[]>([]);
  const [projectsLoading, setProjectsLoading] = useState(true);
  const [projectsError, setProjectsError] = useState<string | null>(null);
  const [selectedId, setSelectedId] = useState<string | null>(null);

  const loadProjects = useCallback(async () => {
    setProjectsLoading(true);
    setProjectsError(null);
    try {
      setProjects(await api.projects());
    } catch (err) {
      setProjectsError(getErrorMessage(err));
      setProjects([]);
    } finally {
      setProjectsLoading(false);
    }
  }, []);

  useEffect(() => {
    void loadProjects();
  }, [loadProjects]);

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const result = await api.memories({
        q: filters.q || undefined,
        project_id: filters.projectId || undefined,
        type: filters.type || undefined,
        status: filters.status || undefined,
        limit: pageSize,
        offset: (page - 1) * pageSize,
      });
      setData(result);
    } catch (err) {
      setError(getErrorMessage(err));
      setData(null);
    } finally {
      setLoading(false);
    }
  }, [filters, page, pageSize]);

  useEffect(() => {
    void load();
  }, [load]);

  const syncUrl = (next: Filters) => {
    const params: Record<string, string> = {};
    if (next.q) params.q = next.q;
    if (next.projectId) params.project_id = next.projectId;
    if (next.type) params.type = next.type;
    if (next.status) params.status = next.status;
    setSearchParams(params, { replace: true });
  };

  const applyFilters = (patch: Partial<Filters>) => {
    const next: Filters = { ...filters, ...patch };
    setFilters(next);
    setPage(1);
    syncUrl(next);
  };

  const handleSearch = () => {
    applyFilters({ q: qInput.trim(), type: typeInput.trim() });
  };

  const handleReset = () => {
    const empty: Filters = { q: '', type: '' };
    setFilters(empty);
    setQInput('');
    setTypeInput('');
    setPage(1);
    setSearchParams({}, { replace: true });
  };

  const totalForPagination = useMemo(() => {
    if (!data) return undefined;
    if (data.totalKnown) return data.total;
    // Unknown total: keep the next-page affordance while items fill a page.
    return (page - 1) * pageSize + data.items.length + (data.items.length >= pageSize ? 1 : 0);
  }, [data, page, pageSize]);

  const columns: ColumnsType<MemoryRecord> = [
    {
      title: '内容摘要',
      dataIndex: 'content_snippet',
      render: (_value, record) => {
        const text = record.content_snippet ?? record.content ?? '';
        return (
          <div className="memory-cell">
            <div className="memory-snippet">
              {text ? truncate(text, 240) : <span className="muted">（无内容）</span>}
            </div>
            <div className="memory-snippet-meta">
              {record.content_length !== undefined
                ? `${record.content_length} 字符`
                : '长度未知'}
              {record.content_truncated ? ' · 列表已截断' : ''}
            </div>
          </div>
        );
      },
    },
    {
      title: '项目',
      dataIndex: 'project_id',
      width: 132,
      ellipsis: true,
      render: (value: string | undefined) =>
        value ? <Tag className="mono-tag">{value}</Tag> : '—',
    },
    {
      title: '类型',
      dataIndex: 'type',
      width: 150,
      ellipsis: true,
      render: (value: string | undefined) =>
        value ? <Tag color="blue">{value}</Tag> : '—',
    },
    {
      title: '状态',
      dataIndex: 'status',
      width: 104,
      render: (value: string | undefined) => <MemoryStatusTag status={value} />,
    },
    {
      title: '版本',
      dataIndex: 'version',
      width: 78,
      render: (value: number | undefined) =>
        value === undefined ? '—' : <span className="mono-sm">v{value}</span>,
    },
    {
      title: '更新时间',
      dataIndex: 'updated_at',
      width: 172,
      render: (value: number | undefined) => <span className="mono-sm">{formatDateTime(value)}</span>,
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
            setSelectedId(record.memory_id);
          }}
        >
          详情
        </Button>
      ),
    },
  ];

  return (
    <div className="page">
      <PageHeader
        title="记忆"
        description="检索、审阅并治理共享记忆。编辑采用 CAS 版本校验，删除为软删除。"
        extra={
          <Button icon={<ReloadOutlined />} loading={loading} onClick={() => void load()}>
            刷新
          </Button>
        }
      />

      <Card className="filter-card" size="small">
        <div className="filter-bar">
          <Input
            className="filter-search"
            allowClear
            prefix={<SearchOutlined />}
            placeholder="搜索记忆内容"
            value={qInput}
            maxLength={200}
            onChange={(event) => {
              setQInput(event.target.value);
              if (!event.target.value) {
                applyFilters({ q: '' });
              }
            }}
            onPressEnter={handleSearch}
          />
          <AutoComplete
            className="filter-type"
            allowClear
            options={KNOWN_TYPES.map((type) => ({ value: type }))}
            placeholder="类型，如 decision/arch"
            value={typeInput}
            onChange={setTypeInput}
            onInputKeyDown={(event) => {
              if (event.key === 'Enter') handleSearch();
            }}
          />
          <Select
            className="filter-project"
            allowClear
            showSearch
            loading={projectsLoading}
            placeholder={projectsError ? '项目列表不可用' : '全部项目'}
            value={filters.projectId}
            options={projects.map((project) => ({
              value: project.projectId,
              label: project.projectId,
            }))}
            filterOption={(input, option) =>
              String(option?.label ?? '').toLowerCase().includes(input.toLowerCase())
            }
            onChange={(value: string | undefined) => applyFilters({ projectId: value })}
          />
          <Select
            className="filter-status"
            allowClear
            placeholder="全部状态"
            value={filters.status}
            options={MEMORY_STATUSES.map((status) => ({
              value: status,
              label: `${MEMORY_STATUS_META[status].label}（${status}）`,
            }))}
            onChange={(value: string | undefined) => applyFilters({ status: value })}
          />
          <Space>
            <Button type="primary" icon={<SearchOutlined />} onClick={handleSearch}>
              查询
            </Button>
            <Button onClick={handleReset}>重置</Button>
          </Space>
        </div>
        {projectsError ? (
          <Typography.Text type="danger" className="filter-hint">
            项目列表加载失败：{projectsError}
          </Typography.Text>
        ) : null}
      </Card>

      {error ? (
        <Alert
          type="error"
          showIcon
          className="page-alert"
          message="加载记忆列表失败"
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
        title="记忆列表"
        extra={
          <Typography.Text type="secondary">
            {data?.totalKnown
              ? `共 ${data.total} 条`
              : data
                ? `当前显示 ${data.items.length} 条，总数未知`
                : '—'}
          </Typography.Text>
        }
      >
        <Table<MemoryRecord>
          rowKey={(record) => record.memory_id}
          size="middle"
          loading={loading}
          columns={columns}
          dataSource={data?.items ?? []}
          scroll={{ x: 980 }}
          rowClassName="clickable-row"
          locale={{
            emptyText: error ? '加载失败' : '没有匹配的记忆',
          }}
          onRow={(record) => ({
            onClick: () => setSelectedId(record.memory_id),
          })}
          pagination={{
            current: page,
            pageSize,
            total: totalForPagination,
            showSizeChanger: true,
            pageSizeOptions: [10, 20, 50, 100],
            showTotal: (total, range) =>
              data?.totalKnown
                ? `第 ${range[0]}-${range[1]} 条，共 ${total} 条`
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

      <MemoryDrawer
        memoryId={selectedId}
        open={selectedId !== null}
        onClose={() => setSelectedId(null)}
        onChanged={() => void load()}
      />
    </div>
  );
}
