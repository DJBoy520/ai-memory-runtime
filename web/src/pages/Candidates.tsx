import {
  CheckOutlined,
  CloseOutlined,
  ReloadOutlined,
  SearchOutlined,
} from '@ant-design/icons';
import {
  Alert,
  App,
  AutoComplete,
  Button,
  Card,
  Descriptions,
  Drawer,
  Empty,
  Form,
  Grid,
  Input,
  InputNumber,
  Modal,
  Progress,
  Space,
  Table,
  Tag,
  Typography,
} from 'antd';
import type { ColumnsType } from 'antd/es/table';
import { useCallback, useEffect, useState } from 'react';
import { api, getErrorMessage, isVersionConflict } from '../api';
import ConfirmAction from '../components/ConfirmAction';
import JsonBlock from '../components/JsonBlock';
import PageHeader from '../components/PageHeader';
import {
  CandidateStateTag,
  MemoryStatusTag,
  OperationTag,
  RoleTag,
} from '../components/StatusTag';
import type { Candidate, CandidatePage, ProjectSummary } from '../types';
import {
  formatDateTime,
  formatPercent,
  isRecord,
  pickString,
  toPercent,
  truncate,
} from '../utils';

function isUpdateCandidate(candidate: Candidate): boolean {
  return (candidate.operation ?? '').toUpperCase() === 'UPDATE';
}

function candidateState(candidate: Candidate): string {
  return (candidate.state ?? '').toUpperCase();
}

function confidenceOf(candidate: Candidate): number | undefined {
  return candidate.llm_confidence ?? candidate.confidence ?? undefined;
}

function SpanList({ spans }: { spans: unknown[] }) {
  if (!spans.length) {
    return <Typography.Text type="secondary">无可展示的提取片段</Typography.Text>;
  }
  return (
    <div className="span-list">
      {spans.map((span, index) => {
        if (typeof span === 'string') {
          return (
            <blockquote className="span-quote" key={`span-${index}`}>
              {span}
            </blockquote>
          );
        }
        if (isRecord(span)) {
          const text = pickString(span, 'span', 'text', 'quote', 'content', 'excerpt');
          const messageId = pickString(span, 'message_id', 'source_message_id');
          if (text) {
            return (
              <blockquote className="span-quote" key={`span-${index}`}>
                {text}
                {messageId ? <div className="span-source">来源：{messageId}</div> : null}
              </blockquote>
            );
          }
          return (
            <div className="span-json" key={`span-${index}`}>
              <JsonBlock value={span} maxHeight={180} />
            </div>
          );
        }
        return (
          <blockquote className="span-quote" key={`span-${index}`}>
            {String(span)}
          </blockquote>
        );
      })}
    </div>
  );
}

export default function Candidates() {
  const screens = Grid.useBreakpoint();
  const { message } = App.useApp();
  const [projects, setProjects] = useState<ProjectSummary[]>([]);
  const [projectsLoading, setProjectsLoading] = useState(true);
  const [projectsError, setProjectsError] = useState<string | null>(null);
  const [project, setProject] = useState('');
  const [projectDraft, setProjectDraft] = useState('');
  const [data, setData] = useState<CandidatePage | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [selected, setSelected] = useState<Candidate | null>(null);
  const [approveOpen, setApproveOpen] = useState(false);
  const [approveSaving, setApproveSaving] = useState(false);
  const [approveError, setApproveError] = useState<string | null>(null);
  const [rejectOpen, setRejectOpen] = useState(false);
  const [approveForm] = Form.useForm<{ expected_version?: number; change_reason?: string }>();

  const loadProjects = useCallback(async () => {
    setProjectsLoading(true);
    setProjectsError(null);
    try {
      const list = await api.projects();
      setProjects(list);
      if (list.length) {
        setProject((current) => current || list[0].projectId);
        setProjectDraft((current) => current || list[0].projectId);
      }
    } catch (err) {
      setProjects([]);
      setProjectsError(getErrorMessage(err));
    } finally {
      setProjectsLoading(false);
    }
  }, []);

  useEffect(() => {
    void loadProjects();
  }, [loadProjects]);

  const load = useCallback(async () => {
    if (!project) {
      setData(null);
      setError(null);
      setLoading(false);
      return;
    }
    setLoading(true);
    setError(null);
    try {
      setData(await api.candidates(project));
    } catch (err) {
      setData(null);
      setError(getErrorMessage(err));
    } finally {
      setLoading(false);
    }
  }, [project]);

  useEffect(() => {
    void load();
  }, [load]);

  useEffect(() => {
    if (approveOpen && selected) {
      approveForm.setFieldsValue({
        expected_version: selected.target_memory?.version,
        change_reason: '',
      });
      setApproveError(null);
    }
  }, [approveOpen, selected, approveForm]);

  const applyProject = () => {
    const next = projectDraft.trim();
    if (!next) return;
    setSelected(null);
    setProject(next);
  };

  const digest = selected?.evidence_digest;
  const updateCandidate = selected ? isUpdateCandidate(selected) : false;
  const state = selected ? candidateState(selected) : '';
  const omittedEvidence = selected?.omitted_evidence_messages ?? 0;
  const targetVersion = selected?.target_memory?.version;
  const canReview = state === 'PROPOSED';
  const canApprove =
    canReview &&
    Boolean(digest) &&
    omittedEvidence === 0 &&
    (!updateCandidate || targetVersion !== undefined);

  const handleApprove = async () => {
    if (!selected) return;
    if (!digest) {
      setApproveError('候选缺少 evidence_digest，无法安全批准。');
      return;
    }
    if (updateCandidate && targetVersion === undefined) {
      setApproveError('UPDATE 候选缺少目标记忆版本号，无法批准。');
      return;
    }
    let values: { expected_version?: number; change_reason?: string };
    try {
      values = await approveForm.validateFields();
    } catch {
      return;
    }
    setApproveSaving(true);
    setApproveError(null);
    try {
      const result = await api.approveCandidate(selected.candidate_id, {
        project_id: selected.project_id ?? project,
        evidence_digest: digest,
        ...(updateCandidate
          ? {
              expected_version: values.expected_version,
              change_reason: values.change_reason?.trim(),
            }
          : {}),
      });
      const memoryId = isRecord(result) ? result.memory_id : undefined;
      void message.success(
        typeof memoryId === 'string'
          ? `候选已批准，写入记忆 ${memoryId}`
          : '候选已批准，已写入共享记忆',
      );
      setApproveOpen(false);
      setSelected(null);
      await load();
    } catch (err) {
      if (isVersionConflict(err)) {
        setApproveError(
          `${getErrorMessage(err)} 目标记忆版本已变化，请关闭本窗口后重新加载候选再审核。`,
        );
        void load();
      } else {
        setApproveError(getErrorMessage(err));
      }
    } finally {
      setApproveSaving(false);
    }
  };

  const columns: ColumnsType<Candidate> = [
    {
      title: '操作',
      dataIndex: 'operation',
      width: 96,
      render: (value: string | undefined) => <OperationTag operation={value} />,
    },
    {
      title: '候选内容',
      dataIndex: 'content',
      width: 330,
      render: (value: string | undefined) => (
        <div className="candidate-content-cell">
          {value ? truncate(value, 220) : <span className="muted">（无内容）</span>}
        </div>
      ),
    },
    {
      title: '目标记忆',
      dataIndex: 'target_memory',
      width: 150,
      render: (_value, record) =>
        record.target_memory?.memory_id ? (
          <Space direction="vertical" size={2}>
            <Typography.Text code className="mono-sm">
              {record.target_memory.memory_id}
            </Typography.Text>
            <Space size={4}>
              <MemoryStatusTag status={record.target_memory.status} />
              {record.target_memory.version !== undefined ? (
                <Tag>v{record.target_memory.version}</Tag>
              ) : null}
            </Space>
          </Space>
        ) : (
          <span className="muted">新建记忆</span>
        ),
    },
    {
      title: '置信度',
      dataIndex: 'llm_confidence',
      width: 105,
      render: (_value, record) => {
        const confidence = confidenceOf(record);
        const percent = toPercent(confidence);
        if (percent === undefined) return <span className="muted">—</span>;
        return (
          <div className="confidence-cell">
            <Progress
              percent={percent}
              size="small"
              showInfo={false}
              strokeColor={percent >= 80 ? '#16a34a' : percent >= 60 ? '#d97706' : '#dc2626'}
            />
            <span className="confidence-value">{formatPercent(confidence)}</span>
          </div>
        );
      },
    },
    {
      title: '证据',
      dataIndex: 'evidence_messages',
      width: 84,
      render: (_value, record) => (
        <Space direction="vertical" size={2}>
          <Tag color="blue">{record.evidence_messages.length} 条消息</Tag>
          {record.omitted_evidence_messages ? (
            <Tag color="orange">缺 {record.omitted_evidence_messages} 条</Tag>
          ) : null}
        </Space>
      ),
    },
    {
      title: '创建时间',
      dataIndex: 'created_at',
      width: 150,
      render: (value: number | undefined) => <span className="mono-sm">{formatDateTime(value)}</span>,
    },
    {
      title: '状态',
      dataIndex: 'state',
      width: 86,
      render: (value: string | undefined) => <CandidateStateTag state={value} />,
    },
    {
      title: '操作',
      key: 'actions',
      width: 70,
      fixed: 'right',
      render: (_value, record) => (
        <Button
          type="link"
          size="small"
          onClick={(event) => {
            event.stopPropagation();
            setSelected(record);
          }}
        >
          审核
        </Button>
      ),
    },
  ];

  return (
    <div className="page">
      <PageHeader
        title="候选审核"
        description="审阅认知蒸馏产生的记忆候选。批准会立即写入共享记忆，所有裁决都会留下审计记录。"
        extra={
          <Button icon={<ReloadOutlined />} loading={loading} onClick={() => void load()}>
            刷新
          </Button>
        }
      />

      <Card className="filter-card" size="small">
        <div className="filter-bar">
          <div className="field-label inline-label">项目</div>
          <AutoComplete
            className="filter-project-wide"
            allowClear
            showSearch
            options={projects.map((item) => ({ value: item.projectId }))}
            value={projectDraft}
            placeholder={projectsLoading ? '正在加载项目…' : '选择或输入项目 ID'}
            onChange={setProjectDraft}
            onSelect={(value: string) => {
              setProjectDraft(value);
              setSelected(null);
              setProject(value);
            }}
            onInputKeyDown={(event) => {
              if (event.key === 'Enter') applyProject();
            }}
          />
          <Button type="primary" icon={<SearchOutlined />} onClick={applyProject}>
            加载
          </Button>
          <Button
            icon={<ReloadOutlined />}
            onClick={() => {
              void loadProjects();
              void load();
            }}
          >
            刷新
          </Button>
          {data && project ? (
            <Typography.Text type="secondary">
              当前项目返回 {data.items.length} 条待审候选
              {data.resultsTruncated ? '（结果已截断）' : ''}
            </Typography.Text>
          ) : null}
        </div>
        {projectsError ? (
          <Typography.Text type="danger" className="filter-hint">
            项目列表加载失败，可直接输入项目 ID：{projectsError}
          </Typography.Text>
        ) : null}
      </Card>

      {error ? (
        <Alert
          type="error"
          showIcon
          className="page-alert"
          message="加载候选列表失败"
          description={error}
          action={
            <Button size="small" onClick={() => void load()}>
              重试
            </Button>
          }
        />
      ) : null}

      {data?.resultsTruncated ? (
        <Alert
          type="warning"
          showIcon
          className="page-alert"
          message="候选结果已截断"
          description="当前项目待审候选较多，接口只返回了部分结果。请处理已返回的候选后刷新。"
        />
      ) : null}

      <Card className="panel-card table-card" title="待审候选">
        {!project ? (
          <Empty description="请选择或输入项目 ID 后加载候选" />
        ) : (
          <Table<Candidate>
            rowKey={(record) => record.candidate_id}
            size="middle"
            loading={loading}
            columns={columns}
            dataSource={data?.items ?? []}
            scroll={{ x: 1000 }}
            rowClassName="clickable-row"
            locale={{
              emptyText: error ? '加载失败' : '当前项目暂无待审候选',
            }}
            onRow={(record) => ({
              onClick: () => setSelected(record),
            })}
            pagination={false}
          />
        )}
      </Card>

      <Drawer
        title="候选审核"
        open={selected !== null}
        width={screens.lg ? 960 : '100%'}
        onClose={() => setSelected(null)}
        className="detail-drawer"
        footer={
          selected ? (
            <div className="drawer-footer">
              <Typography.Text type="secondary">
                候选 ID：<span className="mono-sm">{selected.candidate_id}</span>
              </Typography.Text>
              <Space wrap>
                <Button onClick={() => setSelected(null)}>关闭</Button>
                <Button
                  danger
                  icon={<CloseOutlined />}
                  disabled={!canReview}
                  onClick={() => setRejectOpen(true)}
                >
                  拒绝
                </Button>
                <Button
                  type="primary"
                  icon={<CheckOutlined />}
                  disabled={!canApprove}
                  onClick={() => setApproveOpen(true)}
                >
                  批准
                </Button>
              </Space>
            </div>
          ) : null
        }
      >
        {selected ? (
          <div className="detail-body">
            <div className="candidate-head">
              <Space wrap size={[8, 8]}>
                <OperationTag operation={selected.operation} />
                <CandidateStateTag state={selected.state} />
                <Tag>{selected.project_id ?? project}</Tag>
                {selected.created_at ? (
                  <Typography.Text type="secondary" className="mono-sm">
                    {formatDateTime(selected.created_at)}
                  </Typography.Text>
                ) : null}
              </Space>
              <Typography.Text type="secondary">
                置信度 {formatPercent(confidenceOf(selected))}
              </Typography.Text>
            </div>

            {!canReview ? (
              <Alert
                type="info"
                showIcon
                className="detail-alert"
                message="该候选已被处理"
                description="只有待审核（PROPOSED）候选可以批准或拒绝。"
              />
            ) : null}
            {!digest ? (
              <Alert
                type="error"
                showIcon
                className="detail-alert"
                message="缺少证据摘要，无法批准"
                description="接口未返回 evidence_digest。请刷新候选后重试，或联系管理员检查服务端。"
              />
            ) : null}
            {omittedEvidence > 0 ? (
              <Alert
                type="warning"
                showIcon
                className="detail-alert"
                message="证据视图不完整"
                description={`另有 ${omittedEvidence} 条证据消息未在列表中返回；为保证审核完整性，当前候选不可批准。`}
              />
            ) : null}
            {updateCandidate && targetVersion === undefined ? (
              <Alert
                type="warning"
                showIcon
                className="detail-alert"
                message="缺少目标版本号"
                description="UPDATE 候选没有返回目标记忆版本，无法执行 CAS 批准。"
              />
            ) : null}

            <Alert
              type="warning"
              showIcon
              className="detail-alert"
              message="批准会直接写入共享记忆"
              description="该操作会影响所有 Agent 的检索与引用，并写入管理审计日志。请先核对目标差异与证据。"
            />

            <Descriptions
              size="small"
              bordered
              column={{ xs: 1, sm: 1, md: 2 }}
              className="detail-descriptions"
              items={[
                {
                  key: 'candidate_id',
                  label: '候选 ID',
                  children: (
                    <Typography.Text code copyable={{ text: selected.candidate_id }} className="mono-sm">
                      {selected.candidate_id}
                    </Typography.Text>
                  ),
                },
                { key: 'project', label: '项目', children: selected.project_id ?? project },
                {
                  key: 'session',
                  label: '会话 ID',
                  children: selected.session_id ? (
                    <Typography.Text code className="mono-sm">
                      {selected.session_id}
                    </Typography.Text>
                  ) : (
                    '—'
                  ),
                },
                {
                  key: 'operation',
                  label: '操作',
                  children: <OperationTag operation={selected.operation} />,
                },
                {
                  key: 'confidence',
                  label: '置信度',
                  children: formatPercent(confidenceOf(selected)),
                },
                {
                  key: 'model',
                  label: '生成模型',
                  children: selected.model_name ?? '—',
                },
                {
                  key: 'prompt',
                  label: '提示词版本',
                  children: selected.prompt_version ?? '—',
                },
                {
                  key: 'target',
                  label: '目标记忆',
                  children: selected.target_memory?.memory_id ? (
                    <Space wrap size={4}>
                      <Typography.Text code className="mono-sm">
                        {selected.target_memory.memory_id}
                      </Typography.Text>
                      {selected.target_memory.version !== undefined ? (
                        <Tag>v{selected.target_memory.version}</Tag>
                      ) : null}
                      <MemoryStatusTag status={selected.target_memory.status} />
                    </Space>
                  ) : (
                    '新建记忆'
                  ),
                },
              ]}
            />

            <div className="subsection-title">
              <Typography.Text strong>目标记忆差异</Typography.Text>
            </div>
            <div className={`diff-grid ${updateCandidate ? '' : 'diff-single'}`}>
              {updateCandidate ? (
                <div className="diff-panel diff-old">
                  <div className="diff-label">
                    当前内容
                    {selected.target_memory?.version !== undefined
                      ? ` · v${selected.target_memory.version}`
                      : ''}
                  </div>
                  <div className="diff-content">
                    {selected.target_memory?.content || (
                      <span className="muted">目标内容不可用</span>
                    )}
                  </div>
                </div>
              ) : null}
              <div className="diff-panel diff-new">
                <div className="diff-label">{updateCandidate ? '建议内容' : '提取内容'}</div>
                <div className="diff-content">
                  {selected.content || <span className="muted">候选内容为空</span>}
                </div>
              </div>
            </div>

            {selected.rationale ? (
              <>
                <div className="subsection-title">
                  <Typography.Text strong>候选理由</Typography.Text>
                </div>
                <div className="rationale-box">{selected.rationale}</div>
              </>
            ) : null}

            <div className="subsection-title">
              <Space wrap>
                <Typography.Text strong>证据摘要</Typography.Text>
                <Tag color={digest ? 'green' : 'red'}>{digest ? '已提供' : '缺失'}</Tag>
              </Space>
            </div>
            {digest ? (
              <div className="digest-box">
                <Typography.Text code copyable={{ text: digest }} className="digest-text">
                  {digest}
                </Typography.Text>
              </div>
            ) : (
              <Typography.Text type="danger">接口未返回 evidence_digest，禁止批准。</Typography.Text>
            )}

            <div className="subsection-title">
              <Space wrap>
                <Typography.Text strong>证据消息</Typography.Text>
                <Tag>{selected.evidence_messages.length} 条</Tag>
                {selected.evidence_source_ids.length ? (
                  <Typography.Text type="secondary">
                    source ids：{selected.evidence_source_ids.length}
                  </Typography.Text>
                ) : null}
              </Space>
            </div>
            {selected.evidence_messages.length ? (
              <div className="evidence-list">
                {selected.evidence_messages.map((item, index) => (
                  <div className="evidence-card" key={`${item.message_id ?? 'msg'}-${index}`}>
                    <div className="evidence-head">
                      <Space wrap size={[6, 6]}>
                        <RoleTag role={item.role} />
                        <Typography.Text code className="mono-sm">
                          {item.message_id ?? '—'}
                        </Typography.Text>
                        {item.session_id ? (
                          <Typography.Text type="secondary" className="mono-sm">
                            会话 {item.session_id}
                          </Typography.Text>
                        ) : null}
                      </Space>
                      {item.content_truncated ? <Tag color="orange">已截断</Tag> : null}
                    </div>
                    <div className="evidence-body">
                      {item.content || <span className="muted">（证据正文不可用）</span>}
                    </div>
                  </div>
                ))}
              </div>
            ) : (
              <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="接口未返回证据消息" />
            )}

            <div className="subsection-title">
              <Typography.Text strong>提取片段</Typography.Text>
            </div>
            <SpanList spans={selected.extracted_spans} />

            <div className="subsection-title">
              <Typography.Text strong>批准参数</Typography.Text>
            </div>
            <Descriptions
              size="small"
              column={1}
              bordered
              items={[
                {
                  key: 'evidence',
                  label: '证据摘要',
                  children: digest ? '必须随批准请求提交' : '缺失',
                },
                {
                  key: 'expected',
                  label: '期望版本',
                  children: updateCandidate
                    ? targetVersion !== undefined
                      ? `v${targetVersion}（CAS）`
                      : '缺失'
                    : '不适用（新建记忆）',
                },
                {
                  key: 'change_reason',
                  label: '变更原因',
                  children: updateCandidate ? '必填' : '不适用',
                },
              ]}
            />
          </div>
        ) : null}
      </Drawer>

      <Modal
        title="批准候选"
        open={approveOpen}
        okText="确认批准"
        cancelText="取消"
        confirmLoading={approveSaving}
        maskClosable={false}
        onOk={() => void handleApprove()}
        onCancel={() => {
          if (!approveSaving) setApproveOpen(false);
        }}
      >
        <Alert
          type="warning"
          showIcon
          className="confirm-block"
          message="批准将写入共享记忆"
          description={
            updateCandidate
              ? '将按目标记忆版本执行 CAS 更新；若版本已变化，批准会失败。'
              : '将新建一条 ACTIVE 记忆，并关联候选证据。'
          }
        />
        <div className="field-label">证据摘要（evidence_digest）</div>
        <div className="digest-box">
          {digest ? (
            <Typography.Text code copyable={{ text: digest }} className="digest-text">
              {digest}
            </Typography.Text>
          ) : (
            <span className="muted">缺失，无法批准</span>
          )}
        </div>
        <Form form={approveForm} layout="vertical" requiredMark>
          {updateCandidate ? (
            <Form.Item
              name="expected_version"
              label="期望版本（expected_version）"
              rules={[{ required: true, message: 'UPDATE 候选必须提供目标版本' }]}
            >
              <InputNumber min={1} precision={0} style={{ width: '100%' }} disabled={approveSaving} />
            </Form.Item>
          ) : null}
          <Form.Item
            name="change_reason"
            label={updateCandidate ? '变更原因（必填）' : '变更原因（可选）'}
            rules={
              updateCandidate
                ? [
                    { required: true, message: 'UPDATE 候选必须填写变更原因' },
                    {
                      validator: (_, value: string) =>
                        value && value.trim()
                          ? Promise.resolve()
                          : Promise.reject(new Error('变更原因不能为空白')),
                    },
                  ]
                : []
            }
          >
            <Input.TextArea
              autoSize={{ minRows: 3, maxRows: 6 }}
              maxLength={500}
              showCount
              placeholder={
                updateCandidate
                  ? '说明为什么采纳该候选，会写入修订与审计日志'
                  : '可选：说明批准理由'
              }
              disabled={approveSaving}
            />
          </Form.Item>
        </Form>
        {approveError ? (
          <Alert type="error" showIcon message={approveError} className="confirm-block" />
        ) : null}
      </Modal>

      <ConfirmAction
        open={rejectOpen}
        onClose={() => setRejectOpen(false)}
        title="拒绝候选"
        description="拒绝后该候选不会写入共享记忆，拒绝原因会写入审计日志。"
        warning="拒绝操作不可在控制台中撤销。"
        okText="确认拒绝"
        danger
        successMessage="候选已拒绝"
        reason={{
          required: true,
          label: '拒绝原因',
          placeholder: '请说明拒绝原因',
          minLength: 2,
        }}
        onConfirm={async (reason) => {
          if (!selected) throw new Error('候选已关闭');
          await api.rejectCandidate(selected.candidate_id, {
            project_id: selected.project_id ?? project,
            reason: reason ?? '',
          });
          setSelected(null);
          await load();
        }}
      />
    </div>
  );
}
