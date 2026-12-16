import {
  CheckCircleOutlined,
  CopyOutlined,
  DeleteOutlined,
  EditOutlined,
  ExportOutlined,
  ImportOutlined,
  KeyOutlined,
  PlusOutlined,
  ReloadOutlined,
  RobotOutlined,
  SearchOutlined,
  StopOutlined,
} from '@ant-design/icons';
import {
  Alert,
  App,
  Button,
  Card,
  Checkbox,
  Col,
  Drawer,
  Empty,
  Form,
  Grid,
  Input,
  Modal,
  Radio,
  Row,
  Select,
  Skeleton,
  Space,
  Statistic,
  Switch,
  Table,
  Tag,
  Tooltip,
  Typography,
  Upload,
} from 'antd';
import type { ColumnsType } from 'antd/es/table';
import { useCallback, useEffect, useMemo, useState } from 'react';
import { api, getErrorMessage } from '../api';
import ConfirmAction from '../components/ConfirmAction';
import PageHeader from '../components/PageHeader';
import type {
  AgentCreatePayload,
  AgentMutationResult,
  AgentRecord,
  AgentTemplate,
  AgentUpdatePayload,
  AgentsPayload,
  JsonRecord,
} from '../types';
import {
  copyTextToClipboard,
  formatDateTime,
  isRecord,
  uniqueTrimmed,
} from '../utils';

const AGENT_ID_RE = /^[a-z][a-z0-9_-]{0,63}$/;
const RESERVED_AGENT_IDS = new Set(['system', 'admin']);
const TOKEN_MIN_LENGTH = 32;

interface ToolGroup {
  key: string;
  label: string;
  tools: string[];
}

const TOOL_GROUP_DEFS: Array<{ key: string; label: string; tools: string[] }> = [
  {
    key: 'read',
    label: '检索与读取',
    tools: ['memory_search', 'memory_get', 'memory_history'],
  },
  {
    key: 'write',
    label: '写入与治理',
    tools: [
      'memory_create',
      'memory_update',
      'memory_update_status',
      'memory_delete',
      'memory_record',
    ],
  },
  {
    key: 'session',
    label: '会话与交接',
    tools: ['memory_ingest_session', 'session_checkpoint', 'session_get_handoff'],
  },
  {
    key: 'curation',
    label: '候选审核',
    tools: ['memory_candidates', 'memory_approve_candidate'],
  },
];

function groupTools(catalog: string[]): ToolGroup[] {
  const remaining = new Set(catalog);
  const groups: ToolGroup[] = [];
  for (const definition of TOOL_GROUP_DEFS) {
    const tools = definition.tools.filter((tool) => remaining.has(tool));
    if (!tools.length) continue;
    tools.forEach((tool) => remaining.delete(tool));
    groups.push({ key: definition.key, label: definition.label, tools });
  }
  if (remaining.size) {
    groups.push({ key: 'other', label: '其他工具', tools: Array.from(remaining) });
  }
  return groups;
}

interface ToolPickerProps {
  value?: string[];
  onChange?: (tools: string[]) => void;
  catalog: string[];
  disabled?: boolean;
}

function ToolPicker({ value = [], onChange, catalog, disabled }: ToolPickerProps) {
  const groups = useMemo(() => groupTools(catalog), [catalog]);

  const toggle = (tool: string, checked: boolean) => {
    if (!onChange) return;
    if (checked) {
      onChange([...value, tool]);
    } else {
      onChange(value.filter((item) => item !== tool));
    }
  };

  if (!catalog.length) {
    return <Alert type="warning" showIcon message="服务端未返回可用工具目录，暂时无法配置工具。" />;
  }

  return (
    <div className="tool-picker">
      <div className="tool-picker-toolbar">
        <Typography.Text type="secondary">
          已选 {value.length} / {catalog.length} 个工具
        </Typography.Text>
        <Space size={4} wrap>
          <Button
            size="small"
            type="link"
            disabled={disabled || value.length === catalog.length}
            onClick={() => onChange?.(catalog)}
          >
            全选
          </Button>
          <Button
            size="small"
            type="link"
            disabled={disabled || value.length === 0}
            onClick={() => onChange?.([])}
          >
            清空
          </Button>
        </Space>
      </div>
      <div className="tool-group-list">
        {groups.map((group) => (
          <div className="tool-group" key={group.key}>
            <div className="tool-group-head">
              <span>{group.label}</span>
              <span className="muted">
                {group.tools.filter((tool) => value.includes(tool)).length}/{group.tools.length}
              </span>
            </div>
            <div className="tool-grid">
              {group.tools.map((tool) => (
                <Checkbox
                  key={tool}
                  checked={value.includes(tool)}
                  disabled={disabled}
                  onChange={(event) => toggle(tool, event.target.checked)}
                >
                  <span className="mono-sm">{tool}</span>
                </Checkbox>
              ))}
            </div>
          </div>
        ))}
      </div>
    </div>
  );
}

function agentIdValidator(_rule: unknown, value: string | undefined): Promise<void> {
  const normalized = (value ?? '').trim().toLowerCase();
  if (!normalized) return Promise.reject(new Error('请输入 Agent ID'));
  if (!AGENT_ID_RE.test(normalized)) {
    return Promise.reject(new Error('Agent ID 需以小写字母开头，只能包含小写字母、数字、下划线和短横线，最长 64 位'));
  }
  if (RESERVED_AGENT_IDS.has(normalized)) {
    return Promise.reject(new Error('该 Agent ID 为系统保留名称'));
  }
  return Promise.resolve();
}

function tokenValidator(_rule: unknown, value: string | undefined): Promise<void> {
  const normalized = (value ?? '').trim();
  if (!normalized) return Promise.reject(new Error('请粘贴已有 Token，或切换为自动生成'));
  if (normalized.length < TOKEN_MIN_LENGTH) {
    return Promise.reject(new Error(`Token 至少需要 ${TOKEN_MIN_LENGTH} 个字符`));
  }
  if (!/^[\x21-\x7E]+$/.test(normalized)) {
    return Promise.reject(new Error('Token 只能包含可见 ASCII 字符，且不能包含空格'));
  }
  return Promise.resolve();
}

function optionalTokenValidator(_rule: unknown, value: string | undefined): Promise<void> {
  const normalized = (value ?? '').trim();
  if (!normalized) return Promise.resolve();
  return tokenValidator(_rule, normalized);
}

interface TokenReveal {
  agent: AgentRecord;
  token: string;
  title: string;
}

function mcpSnippet(token: string): string {
  return JSON.stringify(
    {
      mcpServers: {
        amr: {
          type: 'http',
          url: 'https://<AMR-GATEWAY>:8443/mcp',
          headers: {
            Authorization: `Bearer ${token}`,
          },
        },
      },
    },
    null,
    2,
  );
}

function maskTokenHint(hint: string): string {
  const tail = hint.slice(-4);
  return tail ? `••••${tail}` : '••••';
}

interface TokenModalProps {
  reveal: TokenReveal | null;
  onClose: () => void;
}

function TokenModal({ reveal, onClose }: TokenModalProps) {
  const { message } = App.useApp();
  const token = reveal?.token ?? '';
  const snippet = reveal ? mcpSnippet(reveal.token) : '';

  const copy = async (text: string) => {
    if (!text) return;
    if (await copyTextToClipboard(text)) {
      void message.success('已复制到剪贴板');
    } else {
      void message.error('复制失败，请手动选择文本');
    }
  };

  return (
    <Modal
      open={reveal !== null}
      title={reveal?.title ?? 'Agent Token'}
      width={720}
      okText="我已保存"
      cancelButtonProps={{ style: { display: 'none' } }}
      maskClosable={false}
      keyboard={false}
      onOk={onClose}
      onCancel={onClose}
    >
      {reveal ? (
        <div className="token-reveal">
          <Alert
            type="warning"
            showIcon
            message="此 Token 只显示一次"
            description="关闭窗口后无法再次查看。如果丢失，只能轮换 Token；轮换后旧 Token 立即失效。"
          />
          <div className="token-agent-line">
            Agent：
            {reveal.agent.display_name !== reveal.agent.agent_id ? (
              <>
                <Typography.Text strong>{reveal.agent.display_name}</Typography.Text>{' '}
              </>
            ) : null}
            <Typography.Text code>{reveal.agent.agent_id}</Typography.Text>
          </div>
          <div className="field-label">Bearer Token</div>
          <Space.Compact block>
            <Input readOnly value={token} onFocus={(event) => event.currentTarget.select()} />
            <Button icon={<CopyOutlined />} onClick={() => void copy(token)}>
              复制 Token
            </Button>
          </Space.Compact>
          <div className="token-section-head">
            <div className="field-label">MCP 配置片段</div>
            <Button size="small" type="link" icon={<CopyOutlined />} onClick={() => void copy(snippet)}>
              复制片段
            </Button>
          </div>
          <pre className="token-snippet">{snippet}</pre>
          <Typography.Text type="secondary" className="field-hint">
            将 <Typography.Text code>&lt;AMR-GATEWAY&gt;</Typography.Text> 替换为实际 HTTPS 网关地址（通常为部署机的 8443 端口）。
            不要把 Token 写入仓库、日志或聊天记录；生产环境建议由客户端从 0600 权限的私有文件读取。
          </Typography.Text>
        </div>
      ) : null}
    </Modal>
  );
}

interface CreateDrawerProps {
  open: boolean;
  templates: AgentTemplate[];
  toolCatalog: string[];
  width: number | string;
  onClose: () => void;
  onCreated: (result: AgentMutationResult) => void;
}

interface CreateFormValues {
  agent_id: string;
  display_name?: string;
  tools: string[];
  enabled: boolean;
  token?: string;
}

function CreateAgentDrawer({
  open,
  templates,
  toolCatalog,
  width,
  onClose,
  onCreated,
}: CreateDrawerProps) {
  const { message } = App.useApp();
  const [form] = Form.useForm<CreateFormValues>();
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [templateKey, setTemplateKey] = useState<string | undefined>();
  const [tokenMode, setTokenMode] = useState<'generate' | 'paste'>('generate');

  useEffect(() => {
    if (!open) return;
    const preferred =
      templates.find((template) => template.key === 'readwrite') ?? templates[0];
    setTemplateKey(preferred?.key);
    setTokenMode('generate');
    setError(null);
    setSubmitting(false);
    form.resetFields();
    form.setFieldsValue({
      agent_id: '',
      display_name: '',
      tools: preferred?.tools ?? [],
      enabled: true,
      token: '',
    });
  }, [open, templates, form]);

  const applyTemplate = (key: string | undefined) => {
    setTemplateKey(key);
    if (!key) return;
    const template = templates.find((item) => item.key === key);
    if (template) form.setFieldValue('tools', template.tools);
  };

  const switchTokenMode = (mode: 'generate' | 'paste') => {
    setTokenMode(mode);
    form.setFieldValue('token', '');
  };

  const submit = async (values: CreateFormValues) => {
    setError(null);
    const tools = uniqueTrimmed(values.tools ?? []);
    if (!tools.length) {
      setError('请至少选择一个工具。');
      return;
    }
    const displayName = values.display_name?.trim();
    const pastedToken = tokenMode === 'paste' ? values.token?.trim() : undefined;
    const payload: AgentCreatePayload = {
      agent_id: values.agent_id.trim().toLowerCase(),
      tools,
      enabled: values.enabled,
      ...(displayName ? { display_name: displayName } : {}),
      ...(pastedToken ? { token: pastedToken } : {}),
    };
    setSubmitting(true);
    try {
      const result = await api.createAgent(payload);
      if (!result.auditRecorded) void message.warning('Agent 变更已保存，但未确认审计记录。请检查审计日志，无需重复操作。', 12);
      void message.success('Agent 已创建');
      onCreated(result);
    } catch (err) {
      setError(getErrorMessage(err));
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <Drawer
      open={open}
      width={width}
      title="添加 Agent"
      onClose={() => {
        if (!submitting) onClose();
      }}
      maskClosable={!submitting}
      destroyOnHidden
      footer={
        <div className="drawer-footer">
          <Typography.Text type="secondary">
            Agent 创建后会立即写入注册表，并生成一次性 Token。
          </Typography.Text>
          <Space>
            <Button onClick={onClose} disabled={submitting}>
              取消
            </Button>
            <Button type="primary" loading={submitting} onClick={() => form.submit()}>
              创建 Agent
            </Button>
          </Space>
        </div>
      }
    >
      <Alert
        type="info"
        showIcon
        className="page-alert"
        message="为 Agent 分配独立身份与最小工具集"
        description="工具授权决定该 Agent 能调用的 MCP 方法；工具集不是项目级数据隔离，仍需按 Agent 身份审查项目访问。"
      />
      {error ? <Alert type="error" showIcon closable className="page-alert" message="创建失败" description={error} onClose={() => setError(null)} /> : null}
      <Form<CreateFormValues>
        form={form}
        layout="vertical"
        autoComplete="off"
        onFinish={(values) => void submit(values)}
        disabled={submitting}
      >
        <Form.Item
          name="agent_id"
          label="Agent ID"
          normalize={(value: string) => value.toLowerCase()}
          rules={[{ required: true, message: '请输入 Agent ID' }, { validator: agentIdValidator }]}
          extra="小写字母开头，可包含数字、下划线和短横线；创建后不可修改。"
        >
          <Input placeholder="例如 dsh、claude-code" maxLength={64} showCount autoFocus />
        </Form.Item>
        <Form.Item
          name="display_name"
          label="显示名称"
          rules={[{ max: 80, message: '显示名称不能超过 80 个字符' }]}
          extra="留空时使用 Agent ID。"
        >
          <Input placeholder="例如 DeepSeek Harness" maxLength={80} />
        </Form.Item>
        <Form.Item label="工具模板">
          <Select
            allowClear
            placeholder="选择模板快速填充工具集"
            value={templateKey}
            options={templates.map((template) => ({
              value: template.key,
              label: `${template.label}（${template.tools.length} 个工具）`,
            }))}
            onChange={(value: string | undefined) => applyTemplate(value)}
          />
          <Typography.Text type="secondary" className="field-hint">
            模板只是起点，可在下方继续勾选或取消工具。
          </Typography.Text>
        </Form.Item>
        <Form.Item
          name="tools"
          label="允许的工具"
          rules={[
            { required: true, message: '请至少选择一个工具' },
            {
              validator: (_rule, value: string[] | undefined) =>
                value && value.length
                  ? Promise.resolve()
                  : Promise.reject(new Error('请至少选择一个工具')),
            },
          ]}
        >
          <ToolPicker catalog={toolCatalog} />
        </Form.Item>
        <Form.Item name="enabled" label="启用状态" valuePropName="checked">
          <Switch checkedChildren="已启用" unCheckedChildren="已禁用" />
        </Form.Item>
        <Form.Item label="Token">
          <Radio.Group
            value={tokenMode}
            onChange={(event) => switchTokenMode(event.target.value as 'generate' | 'paste')}
            options={[
              { value: 'generate', label: '自动生成' },
              { value: 'paste', label: '粘贴已有 Token' },
            ]}
          />
          <Typography.Text type="secondary" className="field-hint">
            {tokenMode === 'generate'
              ? '创建成功后生成一个一次性 Token，仅展示一次。'
              : '粘贴现有 Token 可保留客户端已有配置；Token 至少 32 个字符。'}
          </Typography.Text>
        </Form.Item>
        {tokenMode === 'paste' ? (
          <Form.Item
            name="token"
            label="已有 Token"
            rules={[{ required: true, message: '请粘贴已有 Token，或切换为自动生成' }, { validator: tokenValidator }]}
          >
            <Input.Password placeholder="至少 32 个可见 ASCII 字符" autoComplete="new-password" />
          </Form.Item>
        ) : null}
      </Form>
    </Drawer>
  );
}

interface EditDrawerProps {
  agent: AgentRecord | null;
  toolCatalog: string[];
  width: number | string;
  onClose: () => void;
  onSaved: (agent: AgentRecord) => void;
  onRotate: (agent: AgentRecord) => void;
  onDelete: (agent: AgentRecord) => void;
}

interface EditFormValues {
  display_name?: string;
  tools: string[];
  enabled: boolean;
  token?: string;
}

function EditAgentDrawer({
  agent,
  toolCatalog,
  width,
  onClose,
  onSaved,
  onRotate,
  onDelete,
}: EditDrawerProps) {
  const { message } = App.useApp();
  const [form] = Form.useForm<EditFormValues>();
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    if (!agent) return;
    setError(null);
    setSubmitting(false);
    form.resetFields();
    form.setFieldsValue({
      display_name: agent.display_name,
      tools: agent.tools,
      enabled: agent.enabled,
      token: '',
    });
  }, [agent, form]);

  const submit = async (values: EditFormValues) => {
    if (!agent) return;
    setError(null);
    const tools = uniqueTrimmed(values.tools ?? []);
    if (!tools.length) {
      setError('请至少选择一个工具。');
      return;
    }
    const displayName = values.display_name?.trim();
    const replacementToken = values.token?.trim();
    const payload: AgentUpdatePayload = {
      tools,
      enabled: values.enabled,
      ...(displayName ? { display_name: displayName } : {}),
      ...(replacementToken ? { token: replacementToken } : {}),
    };
    setSubmitting(true);
    try {
      const result = await api.updateAgent(agent.agent_id, payload);
      if (!result.auditRecorded) void message.warning('Agent 变更已保存，但未确认审计记录。请检查审计日志，无需重复操作。', 12);
      void message.success('Agent 配置已更新');
      onSaved(result.agent);
    } catch (err) {
      setError(getErrorMessage(err));
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <Drawer
      open={agent !== null}
      width={width}
      title={agent ? `编辑 Agent · ${agent.agent_id}` : '编辑 Agent'}
      onClose={() => {
        if (!submitting) onClose();
      }}
      maskClosable={!submitting}
      destroyOnHidden
      footer={
        <div className="drawer-footer">
          <Typography.Text type="secondary">留空显示名称将保持当前名称。</Typography.Text>
          <Space>
            <Button onClick={onClose} disabled={submitting}>
              取消
            </Button>
            <Button type="primary" loading={submitting} onClick={() => form.submit()}>
              保存更改
            </Button>
          </Space>
        </div>
      }
    >
      {agent ? (
        <>
          <Alert
            type="info"
            showIcon
            className="page-alert"
            message="修改会热加载到后续请求"
            description="禁用 Agent 会阻止其后续 MCP 调用；正在运行的任务可能仍持有旧连接。"
          />
          {error ? <Alert type="error" showIcon closable className="page-alert" message="保存失败" description={error} onClose={() => setError(null)} /> : null}
          <div className="agent-meta-strip">
            <span>
              <span className="muted">Token：</span>
              <Typography.Text code>
                {agent.token_configured ? maskTokenHint(agent.token_hint) : '未配置'}
              </Typography.Text>
            </span>
            <span>
              <span className="muted">更新时间：</span>
              {formatDateTime(agent.updated_at)}
            </span>
          </div>
          <Form<EditFormValues>
            form={form}
            layout="vertical"
            autoComplete="off"
            onFinish={(values) => void submit(values)}
            disabled={submitting}
          >
            <Form.Item
              name="display_name"
              label="显示名称"
              rules={[{ max: 80, message: '显示名称不能超过 80 个字符' }]}
            >
              <Input placeholder={agent.agent_id} maxLength={80} />
            </Form.Item>
            <Form.Item name="enabled" label="启用状态" valuePropName="checked">
              <Switch checkedChildren="已启用" unCheckedChildren="已禁用" />
            </Form.Item>
            <Form.Item
              name="token"
              label="替换 Token（留空不修改）"
              rules={[{ validator: optionalTokenValidator }]}
              extra="输入新 Token 后保存，旧 Token 立即失效；请通过安全渠道交给客户端。"
            >
              <Input.Password
                placeholder="留空保留当前 Token"
                autoComplete="new-password"
                spellCheck={false}
              />
            </Form.Item>
            <Form.Item
              name="tools"
              label="允许的工具"
              rules={[
                { required: true, message: '请至少选择一个工具' },
                {
                  validator: (_rule, value: string[] | undefined) =>
                    value && value.length
                      ? Promise.resolve()
                      : Promise.reject(new Error('请至少选择一个工具')),
                },
              ]}
            >
              <ToolPicker catalog={toolCatalog} />
            </Form.Item>
          </Form>
          <div className="agent-danger-zone">
            <div>
              <div className="field-label">其他操作</div>
              <Typography.Text type="secondary" className="field-hint">
                轮换会立即让旧 Token 失效；删除会移除该 Agent 身份，操作不可撤销。
              </Typography.Text>
            </div>
            <Space wrap>
              <Button icon={<KeyOutlined />} onClick={() => onRotate(agent)} disabled={submitting}>
                轮换 Token
              </Button>
              <Button danger icon={<DeleteOutlined />} onClick={() => onDelete(agent)} disabled={submitting}>
                删除 Agent
              </Button>
            </Space>
          </div>
        </>
      ) : null}
    </Drawer>
  );
}

interface DeleteModalProps {
  agent: AgentRecord | null;
  onClose: () => void;
  onDeleted: (agent: AgentRecord) => void;
}

function DeleteAgentModal({ agent, onClose, onDeleted }: DeleteModalProps) {
  const { message } = App.useApp();
  const [typed, setTyped] = useState('');
  const [reason, setReason] = useState('');
  const [error, setError] = useState<string | null>(null);
  const [submitting, setSubmitting] = useState(false);

  useEffect(() => {
    if (!agent) return;
    setTyped('');
    setReason('');
    setError(null);
    setSubmitting(false);
  }, [agent]);

  const remove = async () => {
    if (!agent || typed.trim() !== agent.agent_id) return;
    setError(null);
    setSubmitting(true);
    try {
      const result = await api.deleteAgent(agent.agent_id, reason.trim() || undefined);
      if (!result.auditRecorded) void message.warning('Agent 变更已保存，但未确认审计记录。请检查审计日志，无需重复操作。', 12);
      void message.success(`Agent ${agent.agent_id} 已删除`);
      onDeleted(result.agent);
    } catch (err) {
      setError(getErrorMessage(err));
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <Modal
      open={agent !== null}
      title="删除 Agent"
      okText="确认删除"
      cancelText="取消"
      okButtonProps={{
        danger: true,
        disabled: !agent || typed.trim() !== agent.agent_id,
      }}
      confirmLoading={submitting}
      maskClosable={false}
      onOk={() => void remove()}
      onCancel={() => {
        if (!submitting) onClose();
      }}
    >
      {agent ? (
        <>
          <Alert
            type="error"
            showIcon
            message="删除后该 Agent 的所有 Token 立即失效"
            description="正在使用该 Token 的客户端会失去 AMR 访问。删除不可撤销，审计记录会保留。"
            className="confirm-block"
          />
          <Typography.Paragraph type="secondary" className="confirm-description">
            请输入 <Typography.Text code>{agent.agent_id}</Typography.Text> 以确认删除。
          </Typography.Paragraph>
          <Input
            value={typed}
            onChange={(event) => setTyped(event.target.value)}
            placeholder={agent.agent_id}
            autoComplete="off"
            disabled={submitting}
            autoFocus
          />
          <div className="field-label confirm-block">原因（可选）</div>
          <Input.TextArea
            value={reason}
            onChange={(event) => setReason(event.target.value)}
            placeholder="会写入审计日志"
            autoSize={{ minRows: 2, maxRows: 4 }}
            maxLength={200}
            showCount
            disabled={submitting}
          />
          {error ? <Alert type="error" showIcon message={error} className="confirm-block" /> : null}
        </>
      ) : null}
    </Modal>
  );
}

interface ImportPreview {
  payload: JsonRecord;
  fileName: string;
  total: number;
  existing: number;
}

export default function Agents() {
  const { message } = App.useApp();
  const screens = Grid.useBreakpoint();
  const drawerWidth = screens.md ? 680 : '100%';
  const [data, setData] = useState<AgentsPayload | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [search, setSearch] = useState('');
  const [status, setStatus] = useState<'all' | 'enabled' | 'disabled'>('all');
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(10);
  const [createOpen, setCreateOpen] = useState(false);
  const [editing, setEditing] = useState<AgentRecord | null>(null);
  const [deleteTarget, setDeleteTarget] = useState<AgentRecord | null>(null);
  const [rotateTarget, setRotateTarget] = useState<AgentRecord | null>(null);
  const [tokenReveal, setTokenReveal] = useState<TokenReveal | null>(null);
  const [exporting, setExporting] = useState(false);
  const [importPreview, setImportPreview] = useState<ImportPreview | null>(null);
  const [importError, setImportError] = useState<string | null>(null);
  const [importing, setImporting] = useState(false);

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      setData(await api.agents());
    } catch (err) {
      setError(getErrorMessage(err));
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void load();
  }, [load]);

  const agents = data?.agents ?? [];
  const enabledCount = agents.filter((agent) => agent.enabled).length;
  const disabledCount = agents.length - enabledCount;

  const filtered = useMemo(() => {
    const query = search.trim().toLowerCase();
    return agents.filter((agent) => {
      if (status === 'enabled' && !agent.enabled) return false;
      if (status === 'disabled' && agent.enabled) return false;
      if (!query) return true;
      return (
        agent.agent_id.toLowerCase().includes(query) ||
        agent.display_name.toLowerCase().includes(query)
      );
    });
  }, [agents, search, status]);

  useEffect(() => {
    setPage(1);
  }, [search, status]);

  useEffect(() => {
    const maxPage = Math.max(1, Math.ceil(filtered.length / pageSize));
    if (page > maxPage) setPage(maxPage);
  }, [filtered.length, page, pageSize]);

  const showToken = (result: AgentMutationResult, title: string) => {
    if (result.token) {
      setTokenReveal({ agent: result.agent, token: result.token, title });
    } else {
      void message.warning('操作成功，但服务端未返回 Token；如客户端尚未配置，请轮换 Token。');
    }
  };

  const handleCreated = (result: AgentMutationResult) => {
    setCreateOpen(false);
    showToken(result, 'Agent 已创建');
    void load();
  };

  const handleSaved = (_agent: AgentRecord) => {
    setEditing(null);
    void load();
  };

  const handleDeleted = (_agent: AgentRecord) => {
    setDeleteTarget(null);
    setEditing(null);
    void load();
  };

  const handleExport = async () => {
    setExporting(true);
    try {
      const payload = await api.exportAgents();
      const blob = new Blob([JSON.stringify(payload, null, 2)], {
        type: 'application/json',
      });
      const url = URL.createObjectURL(blob);
      const anchor = document.createElement('a');
      const stamp = new Date().toISOString().replace(/[:.]/g, '-').slice(0, 19);
      anchor.href = url;
      anchor.download = `amr-agents-${stamp}.json`;
      document.body.appendChild(anchor);
      anchor.click();
      anchor.remove();
      window.setTimeout(() => URL.revokeObjectURL(url), 1000);
      void message.success('已导出 Agent 清单（含 Token 哈希，不可直接当 Token 使用；请妥善保管）');
    } catch (err) {
      void message.error(getErrorMessage(err));
    } finally {
      setExporting(false);
    }
  };

  const handleImportFile = async (file: File) => {
    setImportError(null);
    try {
      const text = await file.text();
      const parsed = JSON.parse(text) as unknown;
      if (!isRecord(parsed) || !isRecord(parsed.agents)) {
        void message.error('导入文件必须是包含 agents 对象的 JSON。');
        return;
      }
      const ids = Object.keys(parsed.agents);
      if (!ids.length) {
        void message.warning('导入文件没有 Agent 条目。');
        return;
      }
      const existingIds = new Set(agents.map((agent) => agent.agent_id));
      setImportPreview({
        payload: parsed,
        fileName: file.name,
        total: ids.length,
        existing: ids.filter((id) => existingIds.has(id)).length,
      });
    } catch {
      void message.error('无法解析 JSON 文件。');
    }
  };

  const handleImport = async () => {
    if (!importPreview) return;
    setImportError(null);
    setImporting(true);
    try {
      const result = await api.importAgents(importPreview.payload);
      if (!result.auditRecorded) void message.warning('Agent 变更已保存，但未确认审计记录。请检查审计日志，无需重复操作。', 12);
      void message.success(
        `导入完成：新建 ${result.created ?? '—'} 个，当前共 ${result.total ?? '—'} 个 Agent`,
      );
      setImportPreview(null);
      await load();
    } catch (err) {
      setImportError(getErrorMessage(err));
    } finally {
      setImporting(false);
    }
  };

  const columns: ColumnsType<AgentRecord> = [
    {
      title: 'Agent ID',
      dataIndex: 'agent_id',
      width: 190,
      render: (value: string) => (
        <Typography.Text code copyable={{ text: value }} className="mono-sm">
          {value}
        </Typography.Text>
      ),
    },
    {
      title: '显示名称',
      dataIndex: 'display_name',
      width: 180,
      ellipsis: true,
      render: (value: string, record) =>
        value && value !== record.agent_id ? value : <span className="muted">同 Agent ID</span>,
    },
    {
      title: '状态',
      dataIndex: 'enabled',
      width: 104,
      render: (value: boolean) =>
        value ? (
          <Tag color="green" icon={<CheckCircleOutlined />}>
            已启用
          </Tag>
        ) : (
          <Tag icon={<StopOutlined />}>已禁用</Tag>
        ),
    },
    {
      title: '工具',
      dataIndex: 'tool_count',
      width: 96,
      render: (value: number, record) => (
        <Tooltip title={record.tools.length ? record.tools.join('、') : '未分配工具'}>
          <Tag color={value ? 'blue' : 'default'}>{value} 个</Tag>
        </Tooltip>
      ),
    },
    {
      title: 'Token',
      dataIndex: 'token_hint',
      width: 140,
      render: (_value, record) =>
        record.token_configured ? (
          <Tooltip title="仅显示末 4 位；完整 Token 无法查看，只能轮换">
            <Typography.Text code>{maskTokenHint(record.token_hint)}</Typography.Text>
          </Tooltip>
        ) : (
          <Tag>未配置</Tag>
        ),
    },
    {
      title: '更新时间',
      dataIndex: 'updated_at',
      width: 176,
      render: (value: number | undefined) => <span className="mono-sm">{formatDateTime(value)}</span>,
    },
    {
      title: '操作',
      key: 'actions',
      width: 220,
      fixed: screens.md ? 'right' : undefined,
      render: (_value, record) => (
        <Space size={2} wrap>
          <Button type="link" size="small" icon={<EditOutlined />} onClick={() => setEditing(record)}>
            编辑
          </Button>
          <Button
            type="link"
            size="small"
            icon={<KeyOutlined />}
            onClick={() => setRotateTarget(record)}
          >
            轮换
          </Button>
          <Button
            type="link"
            size="small"
            danger
            icon={<DeleteOutlined />}
            onClick={() => setDeleteTarget(record)}
          >
            删除
          </Button>
        </Space>
      ),
    },
  ];

  const headerActions = (
    <Space wrap>
      <Upload
        accept=".json,application/json"
        showUploadList={false}
        disabled={importing || !data}
        beforeUpload={(file) => {
          void handleImportFile(file);
          return false;
        }}
      >
        <Button icon={<ImportOutlined />} disabled={importing || !data}>
          导入
        </Button>
      </Upload>
      <Button
        icon={<ExportOutlined />}
        loading={exporting}
        disabled={!data}
        onClick={() => void handleExport()}
      >
        导出
      </Button>
      <Button
        type="primary"
        icon={<PlusOutlined />}
        disabled={!data}
        onClick={() => setCreateOpen(true)}
      >
        添加 Agent
      </Button>
    </Space>
  );

  return (
    <div className="page">
      <PageHeader
        title="Agent 访问"
        description="管理 Agent 身份、工具授权与访问 Token。所有变更都会写入注册表，并记录管理审计。"
        extra={headerActions}
      />

      <Alert
        type="warning"
        showIcon
        className="page-alert"
        message="准入范围：Unraid 网关与 daemon"
        description={
          <>
            此页面的开关控制 Unraid 网关与 daemon 的 Agent 准入；Ubuntu 本地适配器使用独立
            socket 与令牌文件，需要单独维护。修改会对后续请求热加载，
            <Typography.Text strong>禁用 dsh 可能立即切断当前会话的 AMR 访问</Typography.Text>
            ，请先确认有其他恢复通道。
          </>
        }
      />

      {error && data ? (
        <Alert
          type="error"
          showIcon
          className="page-alert"
          message="刷新 Agent 列表失败，当前显示上次成功获取的数据"
          description={error}
          action={
            <Button size="small" onClick={() => void load()}>
              重试
            </Button>
          }
        />
      ) : null}

      {!data && loading ? (
        <Card className="panel-card">
          <Skeleton active paragraph={{ rows: 8 }} />
        </Card>
      ) : !data ? (
        <Card className="panel-card">
          <Alert
            type="error"
            showIcon
            message="无法加载 Agent 注册表"
            description={error ?? '管理服务未返回 Agent 数据。'}
            action={
              <Button size="small" icon={<ReloadOutlined />} onClick={() => void load()}>
                重试
              </Button>
            }
          />
        </Card>
      ) : (
        <>
          <Row gutter={[16, 16]} className="agent-stats">
            <Col xs={8}>
              <Card className="agent-stat-card" size="small" variant="borderless">
                <Statistic
                  title="Agent 总数"
                  value={agents.length}
                  prefix={<RobotOutlined className="stat-icon" />}
                />
              </Card>
            </Col>
            <Col xs={8}>
              <Card className="agent-stat-card" size="small" variant="borderless">
                <Statistic
                  title="已启用"
                  value={enabledCount}
                  prefix={<CheckCircleOutlined className="stat-icon stat-icon-success" />}
                  valueStyle={{ color: '#16a34a' }}
                />
              </Card>
            </Col>
            <Col xs={8}>
              <Card className="agent-stat-card" size="small" variant="borderless">
                <Statistic
                  title="已禁用"
                  value={disabledCount}
                  prefix={<StopOutlined className="stat-icon stat-icon-muted" />}
                  valueStyle={{ color: disabledCount ? '#d97706' : undefined }}
                />
              </Card>
            </Col>
          </Row>

          <Card className="filter-card" size="small">
            <div className="filter-bar">
              <Input
                className="filter-search"
                allowClear
                prefix={<SearchOutlined />}
                placeholder="搜索 Agent ID 或显示名称"
                value={search}
                maxLength={80}
                onChange={(event) => {
                  setSearch(event.target.value);
                  setPage(1);
                }}
              />
              <Select
                className="filter-status"
                value={status}
                options={[
                  { value: 'all', label: '全部状态' },
                  { value: 'enabled', label: '已启用' },
                  { value: 'disabled', label: '已禁用' },
                ]}
                onChange={(value: 'all' | 'enabled' | 'disabled') => {
                  setStatus(value);
                  setPage(1);
                }}
              />
              <Button icon={<ReloadOutlined />} loading={loading} onClick={() => void load()}>
                刷新
              </Button>
              <Typography.Text type="secondary" className="filter-hint-inline">
                显示 {filtered.length} / {agents.length} 个
              </Typography.Text>
            </div>
          </Card>

          <Card
            className="panel-card table-card"
            title="Agent 列表"
            extra={
              <Typography.Text type="secondary">
                {data.templates.length} 个模板 · {data.toolCatalog.length} 个工具
              </Typography.Text>
            }
          >
            <Table<AgentRecord>
              rowKey={(record) => record.agent_id}
              size="middle"
              loading={loading}
              columns={columns}
              dataSource={filtered}
              scroll={{ x: 1100 }}
              locale={{
                emptyText: error ? (
                  '加载失败'
                ) : agents.length ? (
                  <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="没有匹配的 Agent" />
                ) : (
                  <Empty
                    image={Empty.PRESENTED_IMAGE_SIMPLE}
                    description="还没有 Agent，使用右上角“添加 Agent”创建第一个身份"
                  />
                ),
              }}
              pagination={{
                current: page,
                pageSize,
                showSizeChanger: true,
                pageSizeOptions: [10, 20, 50],
                showTotal: (total) => `共 ${total} 个 Agent`,
                hideOnSinglePage: filtered.length <= pageSize,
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
        </>
      )}

      <CreateAgentDrawer
        open={createOpen}
        templates={data?.templates ?? []}
        toolCatalog={data?.toolCatalog ?? []}
        width={drawerWidth}
        onClose={() => setCreateOpen(false)}
        onCreated={handleCreated}
      />

      <EditAgentDrawer
        agent={editing}
        toolCatalog={data?.toolCatalog ?? []}
        width={drawerWidth}
        onClose={() => setEditing(null)}
        onSaved={handleSaved}
        onRotate={(agent) => {
          setEditing(null);
          setRotateTarget(agent);
        }}
        onDelete={(agent) => {
          setEditing(null);
          setDeleteTarget(agent);
        }}
      />

      <DeleteAgentModal
        agent={deleteTarget}
        onClose={() => setDeleteTarget(null)}
        onDeleted={handleDeleted}
      />

      <ConfirmAction
        open={rotateTarget !== null}
        onClose={() => setRotateTarget(null)}
        title={rotateTarget ? `轮换 ${rotateTarget.agent_id} 的 Token` : '轮换 Token'}
        description="轮换后旧 Token 立即失效，客户端必须更新为新 Token 才能继续访问。"
        warning="正在使用旧 Token 的进程或会话可能中断 AMR 访问；操作不可撤销。"
        okText="确认轮换"
        danger
        successMessage="Token 已轮换，请保存新 Token"
        onConfirm={async () => {
          if (!rotateTarget) return;
          const result = await api.rotateAgentToken(rotateTarget.agent_id);
          if (!result.auditRecorded) void message.warning('Agent 变更已保存，但未确认审计记录。请检查审计日志，无需重复操作。', 12);
          showToken(result, 'Token 已轮换');
          await load();
        }}
      />

      <TokenModal reveal={tokenReveal} onClose={() => setTokenReveal(null)} />

      <Modal
        open={importPreview !== null}
        title="导入 Agent 清单"
        okText="确认导入"
        cancelText="取消"
        confirmLoading={importing}
        onOk={() => void handleImport()}
        onCancel={() => {
          if (!importing) {
            setImportPreview(null);
            setImportError(null);
          }
        }}
        maskClosable={false}
      >
        {importPreview ? (
          <>
            <Alert
              type="warning"
              showIcon
              className="confirm-block"
              message="导入会按 agent_id 覆盖同名 Agent"
              description="同名 Agent 的显示名称、启用状态和工具列表会被替换；请确认文件来源可信。"
            />
            <div className="import-summary">
              <div>
                <span className="muted">文件</span>
                <span className="break-all">{importPreview.fileName}</span>
              </div>
              <div>
                <span className="muted">条目</span>
                <span>{importPreview.total} 个</span>
              </div>
              <div>
                <span className="muted">同名覆盖</span>
                <span>{importPreview.existing} 个</span>
              </div>
            </div>
            <Typography.Paragraph type="secondary" className="field-hint">
              本页导出的文件是脱敏清单，不包含 Token 或 Token 哈希；导入时服务端可能要求每个条目提供
              token 或 token_hash。
            </Typography.Paragraph>
            {importError ? <Alert type="error" showIcon message="导入失败" description={importError} /> : null}
          </>
        ) : null}
      </Modal>
    </div>
  );
}
