import { ReloadOutlined, SearchOutlined } from '@ant-design/icons';
import {
  Alert,
  Button,
  Card,
  Input,
  Select,
  Space,
  Tag,
  Typography,
} from 'antd';
import { useCallback, useEffect, useState } from 'react';
import { api, getErrorMessage } from '../api';
import AuditTable from '../components/AuditTable';
import PageHeader from '../components/PageHeader';
import type { AuditEntry, Paged } from '../types';

export default function Audit() {
  const [memoryInput, setMemoryInput] = useState('');
  const [memoryId, setMemoryId] = useState('');
  const [limit, setLimit] = useState(100);
  const [data, setData] = useState<Paged<AuditEntry> | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      setData(await api.audit({ limit, memory_id: memoryId || undefined }));
    } catch (err) {
      setData(null);
      setError(getErrorMessage(err));
    } finally {
      setLoading(false);
    }
  }, [limit, memoryId]);

  useEffect(() => {
    void load();
  }, [load]);

  const applyMemory = () => {
    setMemoryId(memoryInput.trim());
  };

  return (
    <div className="page">
      <PageHeader
        title="审计"
        description="按时间倒序查看管理端动作与记忆生命周期审计。"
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
            placeholder="按记忆 ID 过滤"
            value={memoryInput}
            onChange={(event) => {
              setMemoryInput(event.target.value);
              if (!event.target.value) {
                setMemoryId('');
              }
            }}
            onPressEnter={applyMemory}
          />
          <Button type="primary" onClick={applyMemory}>
            查询
          </Button>
          <Select
            value={limit}
            style={{ width: 132 }}
            options={[
              { value: 50, label: '最近 50 条' },
              { value: 100, label: '最近 100 条' },
            ]}
            onChange={(value: number) => setLimit(value)}
          />
          <Tag>只读</Tag>
        </div>
      </Card>

      {error ? (
        <Alert
          type="error"
          showIcon
          className="page-alert"
          message="加载审计日志失败"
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
        title="审计日志"
        extra={
          <Space wrap>
            <Typography.Text type="secondary">
              {data?.totalKnown ? `共 ${data.total} 条` : data ? `加载 ${data.items.length} 条` : '—'}
            </Typography.Text>
            {memoryId ? <Tag>记忆：{memoryId}</Tag> : null}
          </Space>
        }
      >
        <AuditTable
          entries={data?.items ?? []}
          loading={loading}
          pageSize={20}
          emptyText={error ? '加载失败' : '暂无审计记录'}
        />
      </Card>
    </div>
  );
}
