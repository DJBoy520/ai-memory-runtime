import {
  DeleteOutlined,
  EditOutlined,
  ReloadOutlined,
  SwapOutlined,
} from '@ant-design/icons';
import {
  Alert,
  App,
  Button,
  Descriptions,
  Drawer,
  Empty,
  Form,
  Grid,
  Input,
  Modal,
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
import {
  api,
  getConflictCurrentVersion,
  getErrorMessage,
  isVersionConflict,
} from '../api';
import type { MemoryDetail, MemoryRevision } from '../types';
import { formatDateTime, formatPercent } from '../utils';
import AuditTable from './AuditTable';
import ConfirmAction from './ConfirmAction';
import JsonBlock from './JsonBlock';
import {
  MEMORY_STATUSES,
  MEMORY_STATUS_META,
  MemoryStatusTag,
  RoleTag,
  normalizeStatusValue,
} from './StatusTag';

interface MemoryDrawerProps {
  memoryId: string | null;
  open: boolean;
  onClose: () => void;
  onChanged: () => void;
}

const STATUS_TRANSITION_OPTIONS = MEMORY_STATUSES.filter((status) => status !== 'DELETED').map(
  (status) => ({
    value: status,
    label: `${MEMORY_STATUS_META[status].label}（${status}）`,
  }),
);

const VALIDITY_LABELS: Record<string, string> = {
  open_ended: '长期有效',
  range: '限定区间',
  ephemeral: '临时有效',
  temporary: '临时有效',
};

const PROTECTION_LABELS: Record<string, string> = {
  NONE: '无',
  PROTECTED: '受保护',
  LOCKED: '锁定',
};

function valueOrDash(value: unknown): string {
  if (value === undefined || value === null || value === '') return '—';
  return String(value);
}

export default function MemoryDrawer({ memoryId, open, onClose, onChanged }: MemoryDrawerProps) {
  const screens = Grid.useBreakpoint();
  const { message } = App.useApp();
  const [detail, setDetail] = useState<MemoryDetail | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [activeTab, setActiveTab] = useState('content');

  const [editOpen, setEditOpen] = useState(false);
  const [statusOpen, setStatusOpen] = useState(false);
  const [deleteOpen, setDeleteOpen] = useState(false);
  const [editSaving, setEditSaving] = useState(false);
  const [statusSaving, setStatusSaving] = useState(false);
  const [editError, setEditError] = useState<string | null>(null);
  const [statusError, setStatusError] = useState<string | null>(null);
  const [editConflict, setEditConflict] = useState<string | null>(null);
  const [nextStatus, setNextStatus] = useState<string | undefined>();
  const [supersededBy, setSupersededBy] = useState('');
  const [editForm] = Form.useForm<{ content: string; change_reason: string }>();

  const load = useCallback(async () => {
    if (!memoryId) return;
    setLoading(true);
    setError(null);
    try {
      setDetail(await api.memory(memoryId));
    } catch (err) {
      setDetail(null);
      setError(getErrorMessage(err));
    } finally {
      setLoading(false);
    }
  }, [memoryId]);

  useEffect(() => {
    if (open && memoryId) {
      setDetail(null);
      setActiveTab('content');
      void load();
    }
  }, [open, memoryId, load]);

  useEffect(() => {
    if (!open) {
      setDetail(null);
      setError(null);
      setEditOpen(false);
      setStatusOpen(false);
      setDeleteOpen(false);
    }
  }, [open]);

  useEffect(() => {
    if (editOpen && detail?.memory) {
      editForm.setFieldsValue({
        content: detail.memory.content ?? '',
        change_reason: '',
      });
      setEditError(null);
      setEditConflict(null);
    }
  }, [editOpen, detail, editForm]);

  useEffect(() => {
    if (statusOpen) {
      setNextStatus(undefined);
      setSupersededBy('');
      setStatusError(null);
    }
  }, [statusOpen]);

  const currentMemory = detail?.memory;
  const currentVersion = currentMemory?.version;
  const isDeleted = normalizeStatusValue(currentMemory?.status) === 'DELETED';

  const handleEdit = async () => {
    if (!memoryId || !currentMemory || currentVersion === undefined) {
      setEditError('缺少当前版本号，无法执行 CAS 更新。请刷新详情后重试。');
      return;
    }
    let values: { content: string; change_reason: string };
    try {
      values = await editForm.validateFields();
    } catch {
      return;
    }
    setEditSaving(true);
    setEditError(null);
    setEditConflict(null);
    try {
      await api.updateMemory(memoryId, {
        content: values.content.trim(),
        expected_version: currentVersion,
        change_reason: values.change_reason.trim(),
      });
      void message.success('记忆内容已更新');
      setEditOpen(false);
      await load();
      onChanged();
    } catch (err) {
      if (isVersionConflict(err)) {
        const latest = getConflictCurrentVersion(err);
        setEditConflict(
          latest !== undefined
            ? `版本冲突：记忆已被更新到 v${latest}，当前面板仍基于 v${currentVersion}。请刷新详情后重新编辑。`
            : `版本冲突：记忆在编辑期间被修改（当前面板基于 v${currentVersion}）。请刷新详情后重新编辑。`,
        );
      }
      setEditError(getErrorMessage(err));
    } finally {
      setEditSaving(false);
    }
  };

  const handleStatus = async () => {
    if (!memoryId) return;
    if (!nextStatus) {
      setStatusError('请选择目标状态。');
      return;
    }
    setStatusSaving(true);
    setStatusError(null);
    try {
      await api.updateMemoryStatus(memoryId, {
        status: nextStatus,
        ...(nextStatus === 'HISTORICAL' && supersededBy.trim()
          ? { superseded_by: supersededBy.trim() }
          : {}),
      });
      void message.success('记忆状态已更新');
      setStatusOpen(false);
      await load();
      onChanged();
    } catch (err) {
      setStatusError(getErrorMessage(err));
    } finally {
      setStatusSaving(false);
    }
  };

  const revisionColumns: ColumnsType<MemoryRevision> = [
    {
      title: '版本',
      dataIndex: 'version',
      width: 84,
      render: (value: number | undefined) => (value === undefined ? '—' : `v${value}`),
    },
    {
      title: '更新时间',
      dataIndex: 'updated_at',
      width: 174,
      render: (value: number | undefined) => <span className="mono-sm">{formatDateTime(value)}</span>,
    },
    {
      title: '更新者',
      dataIndex: 'updated_by_agent',
      width: 140,
      ellipsis: true,
      render: (value: string | undefined) => value || '—',
    },
    {
      title: '变更原因',
      dataIndex: 'change_reason',
      ellipsis: true,
      render: (value: string | null | undefined) => value || <span className="muted">未填写</span>,
    },
  ];

  const metadataItems = currentMemory
    ? [
        { key: 'subject', label: 'subject', children: valueOrDash(currentMemory.subject) },
        { key: 'predicate', label: 'predicate', children: valueOrDash(currentMemory.predicate) },
        { key: 'object', label: 'object', children: valueOrDash(currentMemory.object) },
        {
          key: 'validity',
          label: '有效期',
          children: currentMemory.validity_type
            ? `${VALIDITY_LABELS[currentMemory.validity_type] ?? currentMemory.validity_type}${
                currentMemory.valid_from || currentMemory.valid_to
                  ? ` · ${formatDateTime(currentMemory.valid_from)} ~ ${
                      currentMemory.valid_to ? formatDateTime(currentMemory.valid_to) : '长期'
                    }`
                  : ''
              }`
            : '—',
        },
        { key: 'scope', label: '作用域', children: valueOrDash(currentMemory.scope) },
        {
          key: 'protection',
          label: '保护级别',
          children: currentMemory.protection_level
            ? PROTECTION_LABELS[currentMemory.protection_level] ?? currentMemory.protection_level
            : '—',
        },
        { key: 'conflict_policy', label: '冲突策略', children: valueOrDash(currentMemory.conflict_policy) },
        { key: 'collection', label: '集合', children: valueOrDash(currentMemory.collection_name) },
        {
          key: 'projection',
          label: '同步状态',
          children:
            currentMemory.projection_class || currentMemory.projection_revision !== undefined
              ? `${currentMemory.projection_class ?? '—'} · 记忆版本 v${currentMemory.projection_revision ?? '—'}`
              : '—',
        },
        {
          key: 'superseded_by',
          label: '接替记忆',
          children: currentMemory.superseded_by ? (
            <Typography.Text code copyable={{ text: currentMemory.superseded_by }}>
              {currentMemory.superseded_by}
            </Typography.Text>
          ) : (
            '—'
          ),
        },
        {
          key: 'previous_version',
          label: '上一版本',
          children: currentMemory.previous_version_id ? (
            <Typography.Text code copyable={{ text: currentMemory.previous_version_id }}>
              {currentMemory.previous_version_id}
            </Typography.Text>
          ) : (
            '—'
          ),
        },
        {
          key: 'root',
          label: '根记忆',
          children: currentMemory.root_memory_id ? (
            <Typography.Text code copyable={{ text: currentMemory.root_memory_id }}>
              {currentMemory.root_memory_id}
            </Typography.Text>
          ) : (
            '—'
          ),
        },
        {
          key: 'content_hash',
          label: '内容哈希',
          children: currentMemory.content_hash ? (
            <Typography.Text code className="mono-sm">
              {currentMemory.content_hash}
            </Typography.Text>
          ) : (
            '—'
          ),
        },
        {
          key: 'qdrant',
          label: 'Qdrant Point',
          children: currentMemory.qdrant_point_id ? (
            <Typography.Text code className="mono-sm">
              {currentMemory.qdrant_point_id}
            </Typography.Text>
          ) : (
            '—'
          ),
        },
        { key: 'mention_count', label: '引用次数', children: valueOrDash(currentMemory.mention_count) },
        {
          key: 'last_reconciled',
          label: '最近对账',
          children: currentMemory.last_reconciled_at
            ? formatDateTime(currentMemory.last_reconciled_at)
            : '—',
        },
      ]
    : [];

  return (
    <>
      <Drawer
        title="记忆详情"
        open={open}
        onClose={onClose}
        width={screens.md ? 840 : '100%'}
        className="detail-drawer"
      >
        {loading && !detail ? (
          <Skeleton active paragraph={{ rows: 10 }} />
        ) : error ? (
          <Alert
            type="error"
            showIcon
            message="加载记忆详情失败"
            description={error}
            action={
              <Button size="small" onClick={() => void load()}>
                重试
              </Button>
            }
          />
        ) : detail && currentMemory ? (
          <div className="detail-body">
            <div className="detail-toolbar">
              <Space wrap size={[8, 8]}>
                <MemoryStatusTag status={currentMemory.status} />
                {currentMemory.type ? <Tag color="blue">{currentMemory.type}</Tag> : null}
                {currentMemory.project_id ? <Tag>{currentMemory.project_id}</Tag> : null}
                {currentVersion !== undefined ? <Tag>v{currentVersion}</Tag> : null}
                {currentMemory.content_truncated ? <Tag color="orange">内容截断</Tag> : null}
              </Space>
              <Space wrap size={[8, 8]}>
                <Button icon={<ReloadOutlined />} loading={loading} onClick={() => void load()}>
                  刷新
                </Button>
                <Button
                  type="primary"
                  icon={<EditOutlined />}
                  disabled={isDeleted || currentVersion === undefined}
                  onClick={() => setEditOpen(true)}
                >
                  编辑内容
                </Button>
                <Button icon={<SwapOutlined />} onClick={() => setStatusOpen(true)}>
                  状态流转
                </Button>
                <Button
                  danger
                  icon={<DeleteOutlined />}
                  disabled={isDeleted}
                  onClick={() => setDeleteOpen(true)}
                >
                  软删除
                </Button>
              </Space>
            </div>

            <Typography.Paragraph className="detail-id" copyable={{ text: currentMemory.memory_id }}>
              <Typography.Text code>{currentMemory.memory_id || '—'}</Typography.Text>
            </Typography.Paragraph>

            {isDeleted ? (
              <Alert
                type="error"
                showIcon
                className="detail-alert"
                message="该记忆已被软删除"
                description={
                  <span>
                    {currentMemory.deleted_at
                      ? `删除时间：${formatDateTime(currentMemory.deleted_at)}；`
                      : ''}
                    {currentMemory.deleted_by ? `操作者：${currentMemory.deleted_by}；` : ''}
                    {currentMemory.deletion_reason
                      ? `原因：${currentMemory.deletion_reason}`
                      : '未记录删除原因。'}
                  </span>
                }
              />
            ) : null}

            <Descriptions
              size="small"
              bordered
              column={{ xs: 1, sm: 1, md: 2 }}
              className="detail-descriptions"
              items={[
                {
                  key: 'project',
                  label: '项目',
                  children: valueOrDash(currentMemory.project_id),
                },
                { key: 'type', label: '类型', children: valueOrDash(currentMemory.type) },
                {
                  key: 'status',
                  label: '状态',
                  children: <MemoryStatusTag status={currentMemory.status} />,
                },
                {
                  key: 'version',
                  label: '版本',
                  children: currentVersion === undefined ? '—' : `v${currentVersion}`,
                },
                {
                  key: 'confidence',
                  label: '置信度',
                  children: formatPercent(currentMemory.confidence),
                },
                {
                  key: 'importance',
                  label: '重要度',
                  children: formatPercent(currentMemory.importance),
                },
                {
                  key: 'source',
                  label: '来源 Agent',
                  children: valueOrDash(currentMemory.source_agent ?? currentMemory.created_by_agent),
                },
                {
                  key: 'updated_by',
                  label: '最近更新者',
                  children: valueOrDash(currentMemory.updated_by_agent),
                },
                {
                  key: 'created_at',
                  label: '创建时间',
                  children: formatDateTime(currentMemory.created_at),
                },
                {
                  key: 'updated_at',
                  label: '更新时间',
                  children: formatDateTime(currentMemory.updated_at),
                },
              ]}
            />

            <Tabs
              activeKey={activeTab}
              onChange={setActiveTab}
              className="detail-tabs"
              items={[
                {
                  key: 'content',
                  label: '内容',
                  children: (
                    <div>
                      {currentMemory.content_truncated ? (
                        <Alert
                          type="warning"
                          showIcon
                          className="detail-alert"
                          message="详情接口返回的内容被截断"
                          description="请通过记忆原文或证据消息核对完整内容。"
                        />
                      ) : null}
                      <div className="memory-content">
                        {currentMemory.content || currentMemory.content_snippet || '—'}
                      </div>
                      {currentMemory.content_length !== undefined ? (
                        <Typography.Text type="secondary">
                          内容长度：{currentMemory.content_length} 字符
                        </Typography.Text>
                      ) : null}
                    </div>
                  ),
                },
                {
                  key: 'metadata',
                  label: '元数据',
                  children: (
                    <div>
                      <Descriptions
                        size="small"
                        column={1}
                        bordered
                        items={metadataItems}
                        className="detail-descriptions"
                      />
                      <div className="subsection-title">
                        <Typography.Text strong>source_refs</Typography.Text>
                      </div>
                      {currentMemory.source_refs && currentMemory.source_refs.length ? (
                        <Space wrap>
                          {currentMemory.source_refs.map((ref) => (
                            <Tag key={ref} className="mono-tag">
                              {ref}
                            </Tag>
                          ))}
                        </Space>
                      ) : (
                        <Typography.Text type="secondary">无来源引用</Typography.Text>
                      )}
                      <div className="subsection-title">
                        <Typography.Text strong>conflicts_with</Typography.Text>
                      </div>
                      {currentMemory.conflicts_with && currentMemory.conflicts_with.length ? (
                        <Space wrap>
                          {currentMemory.conflicts_with.map((ref) => (
                            <Tag key={ref} color="red" className="mono-tag">
                              {ref}
                            </Tag>
                          ))}
                        </Space>
                      ) : (
                        <Typography.Text type="secondary">无冲突记忆</Typography.Text>
                      )}
                      <div className="subsection-title">
                        <Typography.Text strong>原始 JSON</Typography.Text>
                      </div>
                      <JsonBlock value={currentMemory.raw} maxHeight={360} />
                    </div>
                  ),
                },
                {
                  key: 'revisions',
                  label: `修订 (${detail.revisions.length})`,
                  children: detail.revisions.length ? (
                    <Table<MemoryRevision>
                      rowKey={(record) =>
                        String(record.id ?? `${record.version ?? 'v'}-${record.updated_at ?? ''}`)
                      }
                      size="small"
                      columns={revisionColumns}
                      dataSource={detail.revisions}
                      pagination={{
                        pageSize: 8,
                        size: 'small',
                        hideOnSinglePage: detail.revisions.length <= 8,
                      }}
                      scroll={{ x: 620 }}
                      expandable={{
                        expandedRowRender: (record) => (
                          <pre className="content-pre">{record.content || '—'}</pre>
                        ),
                      }}
                    />
                  ) : (
                    <Empty description="暂无修订记录" />
                  ),
                },
                {
                  key: 'audit',
                  label: `审计 (${detail.audit.length})`,
                  children: (
                    <AuditTable
                      entries={detail.audit}
                      pageSize={8}
                      emptyText="暂无相关审计记录"
                    />
                  ),
                },
                {
                  key: 'evidence',
                  label: `证据 (${detail.evidence.length})`,
                  children: detail.evidence.length ? (
                    <div className="evidence-list">
                      {detail.evidence.map((item, index) => (
                        <div className="evidence-card" key={`${item.message_id ?? 'evidence'}-${index}`}>
                          <div className="evidence-head">
                            <Space wrap size={[6, 6]}>
                              <RoleTag role={item.role} />
                              {item.source_type ? <Tag>{item.source_type}</Tag> : null}
                              <Typography.Text code className="mono-sm">
                                {item.message_id ?? '—'}
                              </Typography.Text>
                              <Typography.Text type="secondary" className="mono-sm">
                                {formatDateTime(item.created_at)}
                              </Typography.Text>
                            </Space>
                            <Typography.Text type="secondary">
                              证据强度 {formatPercent(item.evidence_strength)}
                            </Typography.Text>
                          </div>
                          <div className="evidence-body">
                            {item.content || <span className="muted">（证据正文不可用）</span>}
                          </div>
                          <div className="evidence-foot">
                            <Typography.Text type="secondary" className="mono-sm">
                              会话 {item.session_id ?? '—'} · seq {item.sequence ?? '—'} · 关联于{' '}
                              {formatDateTime(item.linked_at)}
                            </Typography.Text>
                            {item.content_truncated ? (
                              <Tag color="orange">
                                截断（原长 {item.original_characters ?? '—'} 字符）
                              </Tag>
                            ) : null}
                          </div>
                        </div>
                      ))}
                    </div>
                  ) : (
                    <Empty description="暂无证据消息" />
                  ),
                },
              ]}
            />
          </div>
        ) : (
          <Empty description="未找到记忆" />
        )}
      </Drawer>

      <Modal
        title="编辑记忆内容"
        open={editOpen}
        okText="保存"
        cancelText="取消"
        confirmLoading={editSaving}
        maskClosable={false}
        onOk={() => void handleEdit()}
        onCancel={() => {
          if (!editSaving) setEditOpen(false);
        }}
      >
        <Alert
          type="info"
          showIcon
          className="confirm-block"
          message={`CAS 更新：将以 expected_version = v${currentVersion ?? '—'} 提交`}
          description="若记忆在此期间被其他操作修改，保存会返回版本冲突，需要刷新后重新编辑。"
        />
        {editConflict ? (
          <Alert
            type="warning"
            showIcon
            className="confirm-block"
            message="版本冲突"
            description={editConflict}
            action={
              <Button
                size="small"
                onClick={() => {
                  setEditConflict(null);
                  setEditError(null);
                  void load();
                }}
              >
                刷新详情
              </Button>
            }
          />
        ) : null}
        <Form form={editForm} layout="vertical" requiredMark>
          <Form.Item
            name="content"
            label="内容"
            rules={[
              { required: true, message: '内容不能为空' },
              {
                validator: (_, value: string) =>
                  value && value.trim()
                    ? Promise.resolve()
                    : Promise.reject(new Error('内容不能为空白')),
              },
            ]}
          >
            <Input.TextArea
              autoSize={{ minRows: 10, maxRows: 22 }}
              maxLength={20000}
              showCount
              placeholder="记忆正文"
              disabled={editSaving}
            />
          </Form.Item>
          <Form.Item
            name="change_reason"
            label="变更原因"
            rules={[
              { required: true, message: '请填写变更原因' },
              {
                validator: (_, value: string) =>
                  value && value.trim().length >= 2
                    ? Promise.resolve()
                    : Promise.reject(new Error('变更原因至少需要 2 个字符')),
              },
            ]}
          >
            <Input.TextArea
              autoSize={{ minRows: 3, maxRows: 6 }}
              maxLength={500}
              showCount
              placeholder="说明为什么修改，该原因会写入修订与审计日志"
              disabled={editSaving}
            />
          </Form.Item>
        </Form>
        {editError ? <Alert type="error" showIcon message={editError} className="confirm-block" /> : null}
      </Modal>

      <Modal
        title="记忆状态流转"
        open={statusOpen}
        okText="提交流转"
        cancelText="取消"
        confirmLoading={statusSaving}
        maskClosable={false}
        onOk={() => void handleStatus()}
        onCancel={() => {
          if (!statusSaving) setStatusOpen(false);
        }}
      >
        <Alert
          type="warning"
          showIcon
          className="confirm-block"
          message="状态变更会影响所有 Agent 的检索与引用"
          description="状态流转会写入记忆审计日志。软删除请使用「软删除」操作。"
        />
        <div className="field-label">目标状态</div>
        <Select
          value={nextStatus}
          onChange={setNextStatus}
          options={STATUS_TRANSITION_OPTIONS.filter(
            (option) => option.value !== normalizeStatusValue(currentMemory?.status),
          )}
          placeholder="选择目标状态"
          style={{ width: '100%' }}
          disabled={statusSaving}
        />
        <Typography.Paragraph type="secondary" className="field-hint">
          当前状态：{currentMemory ? MEMORY_STATUS_META[normalizeStatusValue(currentMemory.status)]?.label ?? currentMemory.status ?? '—' : '—'}
        </Typography.Paragraph>
        {nextStatus === 'HISTORICAL' ? (
          <>
            <div className="field-label">接替记忆 ID（可选）</div>
            <Input
              value={supersededBy}
              onChange={(event) => setSupersededBy(event.target.value)}
              placeholder="新版本记忆的 memory_id"
              disabled={statusSaving}
            />
            <Typography.Paragraph type="secondary" className="field-hint">
              若该记忆已被新版本接替，可填写接替它的记忆 ID。
            </Typography.Paragraph>
          </>
        ) : null}
        {statusError ? (
          <Alert type="error" showIcon message={statusError} className="confirm-block" />
        ) : null}
      </Modal>

      <ConfirmAction
        open={deleteOpen}
        onClose={() => setDeleteOpen(false)}
        title="软删除记忆"
        description="记忆将标记为 DELETED 并从常规检索中隐藏，但保留审计与恢复依据。该操作会立即影响所有 Agent。"
        warning="软删除不可在控制台中直接撤销，请确认目标记忆与删除原因。"
        okText="确认软删除"
        danger
        successMessage="记忆已软删除"
        reason={{
          required: true,
          label: '删除原因',
          placeholder: '请说明删除原因（会写入审计日志）',
          minLength: 2,
        }}
        onConfirm={async (reason) => {
          if (!memoryId) throw new Error('缺少记忆 ID');
          await api.deleteMemory(memoryId, reason ?? '');
          onChanged();
          await load();
        }}
      />

    </>
  );
}
