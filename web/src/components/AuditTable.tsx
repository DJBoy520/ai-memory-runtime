import { Table, Typography } from 'antd';
import type { ColumnsType } from 'antd/es/table';
import type { AuditEntry } from '../types';
import { formatDateTime, prettyJson, truncate } from '../utils';
import JsonBlock from './JsonBlock';
import { SourceTag } from './StatusTag';

const AUDIT_ACTION_LABELS: Record<string, string> = {
  create: '创建记忆',
  promote: '提升',
  merge: '合并',
  update: '更新内容',
  supersede: '接替',
  archive: '归档',
  delete: '软删除',
  'admin.login': '管理员登录',
  'admin.logout': '管理员退出',
  'admin.memory.update': '更新记忆',
  'admin.memory.status': '状态流转',
  'admin.memory.delete': '软删除记忆',
  'admin.candidate.approve': '批准候选',
  'admin.candidate.reject': '拒绝候选',
  'admin.outbox.replay': '重新同步记忆任务',
  'admin.agent.create': '创建 Agent',
  'admin.agent.update': '更新 Agent',
  'admin.agent.rotate': '轮换 Agent Token',
  'admin.agent.delete': '删除 Agent',
  'admin.agent.import': '导入 Agent 清单',
  'admin.config.update': '更新系统配置',
  'admin.settings.access': '更新访问规则',
  'admin.settings.tls': '更新 TLS 证书',
  'admin.settings.password': '修改管理密码',
  'admin.model.load': '加载模型',
  'admin.model.unload': '卸载模型',
  'admin.collection.snapshot': '创建集合快照',
};

export function auditActionLabel(action: string | undefined): string {
  if (!action) return '—';
  return AUDIT_ACTION_LABELS[action] ?? action;
}

interface AuditTableProps {
  entries: AuditEntry[];
  loading?: boolean;
  pageSize?: number;
  showSource?: boolean;
  emptyText?: string;
}

export default function AuditTable({
  entries,
  loading = false,
  pageSize = 10,
  showSource = true,
  emptyText = '暂无审计记录',
}: AuditTableProps) {
  const columns: ColumnsType<AuditEntry> = [
    {
      title: '时间',
      dataIndex: 'created_at',
      width: 172,
      render: (value: AuditEntry['created_at']) => <span className="mono-sm">{formatDateTime(value)}</span>,
    },
    {
      title: '来源',
      dataIndex: 'source',
      width: 88,
      render: (value: string | undefined) => <SourceTag source={value} />,
    },
    {
      title: '动作',
      dataIndex: 'action',
      width: 150,
      render: (value: string | undefined) => <span>{auditActionLabel(value)}</span>,
    },
    {
      title: '操作者',
      dataIndex: 'actor',
      width: 120,
      ellipsis: true,
      render: (value: string | undefined) => value || '—',
    },
    {
      title: '记忆 ID',
      dataIndex: 'memory_id',
      width: 190,
      render: (value: string | null | undefined) =>
        value ? (
          <Typography.Text code copyable={{ text: value }} className="mono-sm">
            {value}
          </Typography.Text>
        ) : (
          '—'
        ),
    },
    {
      title: '详情',
      dataIndex: 'detail',
      ellipsis: true,
      render: (value: unknown) => {
        const text = prettyJson(value);
        return <span className="muted">{text === '—' ? '—' : truncate(text.replace(/\s+/g, ' '), 90)}</span>;
      },
    },
  ];

  if (!showSource) {
    columns.splice(1, 1);
  }

  return (
    <Table<AuditEntry>
      rowKey={(record) =>
        [record.source, record.id, record.created_at, record.memory_id, record.action].filter(Boolean).join(':')
      }
      size="small"
      loading={loading}
      columns={columns}
      dataSource={entries}
      scroll={{ x: 860 }}
      locale={{ emptyText }}
      expandable={{
        expandedRowRender: (record) => <JsonBlock value={record.detail} maxHeight={280} />,
        rowExpandable: (record) => record.detail !== undefined && record.detail !== null,
      }}
      pagination={
        pageSize
          ? { pageSize, size: 'small', showSizeChanger: false, hideOnSinglePage: entries.length <= pageSize }
          : false
      }
    />
  );
}
