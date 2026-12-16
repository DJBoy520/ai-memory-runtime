import {
  ApiOutlined,
  CloudServerOutlined,
  ClusterOutlined,
  ControlOutlined,
  DatabaseOutlined,
  ExclamationCircleOutlined,
  ReloadOutlined,
  RobotOutlined,
  SearchOutlined,
  TeamOutlined,
} from '@ant-design/icons';
import {
  Alert,
  App,
  Button,
  Card,
  Collapse,
  Empty,
  Input,
  InputNumber,
  Select,
  Skeleton,
  Space,
  Switch,
  Tag,
  Tooltip,
  Typography,
} from 'antd';
import { useCallback, useEffect, useMemo, useState, type ReactNode } from 'react';
import { api, getErrorMessage } from '../../api';
import JsonBlock from '../../components/JsonBlock';
import type { ConfigField, ConfigUpdateResult, JsonRecord, RuntimeConfig } from '../../types';
import {
  asNumber,
  asString,
  formatDateTime,
  parseMultiline,
  toStringList,
} from '../../utils';

type DraftMap = Record<string, unknown>;

const SECTION_ICONS: Record<string, ReactNode> = {
  模型: <RobotOutlined />,
  服务: <CloudServerOutlined />,
  存储: <DatabaseOutlined />,
  Qdrant: <ClusterOutlined />,
  检索: <SearchOutlined />,
  Agent: <TeamOutlined />,
  外部提炼: <ApiOutlined />,
};

const SECTION_ORDER = ['模型', '服务', '存储', 'Qdrant', '检索', '外部提炼', 'Agent'];

function sectionIcon(section: string): ReactNode {
  return SECTION_ICONS[section] ?? <ControlOutlined />;
}

function toDraftValue(field: ConfigField): unknown {
  switch (field.type) {
    case 'bool':
      return field.value === true;
    case 'int':
    case 'float': {
      const numeric = asNumber(field.value);
      return numeric ?? (field.nullable ? null : undefined);
    }
    case 'list':
      return toStringList(field.value).join('\n');
    case 'secret':
      return '';
    case 'string':
    case 'select':
      return asString(field.value) ?? '';
    case 'readonly':
    default:
      return field.value;
  }
}

function buildDraft(fields: ConfigField[]): DraftMap {
  const draft: DraftMap = {};
  for (const field of fields) draft[field.key] = toDraftValue(field);
  return draft;
}

function displayValue(field: ConfigField): string {
  if (field.type === 'bool') {
    if (field.value === true) return '已启用';
    if (field.value === false) return '已禁用';
    return '—';
  }
  if (field.type === 'list') {
    const list = toStringList(field.value);
    return list.length ? list.join('、') : '—';
  }
  if (field.type === 'secret') return field.configured ? '已配置' : '未配置';
  const value = field.value;
  if (value === null || value === undefined || value === '') return '—';
  if (Array.isArray(value)) {
    const list = value
      .map((item) => (typeof item === 'string' || typeof item === 'number' ? String(item) : ''))
      .filter(Boolean);
    return list.length ? list.join('、') : '—';
  }
  if (typeof value === 'object') {
    try {
      return JSON.stringify(value);
    } catch {
      return String(value);
    }
  }
  return String(value);
}

function isChanged(field: ConfigField, draft: unknown, initial: unknown): boolean {
  switch (field.type) {
    case 'secret':
      return typeof draft === 'string' && draft.trim().length > 0;
    case 'list':
      return (
        parseMultiline(asString(draft) ?? '').join('\n') !==
        parseMultiline(asString(initial) ?? '').join('\n')
      );
    case 'int':
    case 'float':
    case 'bool':
      return draft !== initial;
    case 'string':
    case 'select':
      return (asString(draft) ?? '') !== (asString(initial) ?? '');
    default:
      return false;
  }
}

function validateDraft(field: ConfigField, draft: unknown): string | null {
  switch (field.type) {
    case 'secret':
      return null;
    case 'string': {
      const value = (asString(draft) ?? '').trim();
      if (!value) return '不能为空';
      if (field.key === 'search.local_timezone') {
        try {
          new Intl.DateTimeFormat('zh-CN', { timeZone: value }).format();
        } catch {
          return '无效的 IANA 时区，例如 Asia/Shanghai';
        }
      }
      return null;
    }
    case 'select': {
      const value = asString(draft) ?? '';
      if (!value) return '请选择值';
      if (field.options.length && !field.options.includes(value)) {
        return '值不在允许范围内';
      }
      return null;
    }
    case 'int':
    case 'float': {
      if (draft === null || draft === undefined) {
        return field.nullable ? null : '请输入数值';
      }
      const value = typeof draft === 'number' ? draft : asNumber(draft);
      if (value === undefined || !Number.isFinite(value)) return '请输入有效数值';
      if (field.type === 'int' && !Number.isInteger(value)) return '必须是整数';
      if (field.min !== undefined && value < field.min) return `不能小于 ${field.min}`;
      if (field.max !== undefined && value > field.max) return `不能大于 ${field.max}`;
      return null;
    }
    case 'list':
      return null;
    default:
      return null;
  }
}

function draftToPayload(field: ConfigField, draft: unknown): unknown {
  switch (field.type) {
    case 'bool':
      return draft === true;
    case 'int':
      return Math.trunc(Number(draft));
    case 'float':
      if (draft === null || draft === undefined) return null;
      return Number(draft);
    case 'list':
      return parseMultiline(asString(draft) ?? '');
    case 'string':
      return (asString(draft) ?? '').trim();
    case 'select':
      return asString(draft) ?? '';
    case 'secret':
      return (asString(draft) ?? '').trim();
    default:
      return draft;
  }
}

function sourceTag(field: ConfigField): ReactNode {
  if (field.source === 'override') {
    return (
      <Tooltip title="该值来自运行时覆盖文件，优先于部署 config.yaml">
        <Tag color="blue">运行时覆盖</Tag>
      </Tooltip>
    );
  }
  return (
    <Tooltip title="该值来自部署 config.yaml，尚未被运行时覆盖">
      <Tag>配置文件</Tag>
    </Tooltip>
  );
}

function applyTag(field: ConfigField): ReactNode {
  if (!field.apply) return null;
  return field.apply === 'live' ? (
    <Tag color="cyan">立即生效</Tag>
  ) : (
    <Tag color="orange">重启后生效</Tag>
  );
}

interface FieldControlProps {
  field: ConfigField;
  value: unknown;
  onChange: (value: unknown) => void;
  disabled: boolean;
}

function FieldControl({ field, value, onChange, disabled }: FieldControlProps) {
  switch (field.type) {
    case 'bool':
      return (
        <Switch
          checked={value === true}
          checkedChildren="启用"
          unCheckedChildren="禁用"
          aria-label={field.label}
          disabled={disabled}
          onChange={(checked) => onChange(checked)}
        />
      );
    case 'select':
      return (
        <Select
          value={asString(value)}
          options={field.options.map((option) => ({ value: option, label: option }))}
          placeholder="请选择"
          aria-label={field.label}
          disabled={disabled}
          showSearch
          optionFilterProp="label"
          onChange={(next: string) => onChange(next)}
        />
      );
    case 'int':
    case 'float':
      return (
        <InputNumber
          value={value === null || value === undefined ? null : (value as number)}
          min={field.min}
          max={field.max}
          step={field.type === 'int' ? 1 : 0.1}
          precision={field.type === 'int' ? 0 : undefined}
          placeholder={field.nullable ? '留空表示不设置' : '请输入数值'}
          aria-label={field.label}
          disabled={disabled}
          onChange={(next) => onChange(next ?? null)}
        />
      );
    case 'list':
      return (
        <Input.TextArea
          className="mono-input"
          value={asString(value) ?? ''}
          autoSize={{ minRows: 3, maxRows: 8 }}
          placeholder="每行一个值"
          aria-label={field.label}
          disabled={disabled}
          onChange={(event) => onChange(event.target.value)}
        />
      );
    case 'secret':
      return (
        <Input.Password
          value={asString(value) ?? ''}
          placeholder="留空表示不修改"
          autoComplete="new-password"
          aria-label={field.label}
          disabled={disabled}
          onChange={(event) => onChange(event.target.value)}
        />
      );
    case 'string':
    case 'readonly':
    default:
      return (
        <Input
          value={asString(value) ?? ''}
          placeholder={field.editable ? '请输入值' : '只读'}
          aria-label={field.label}
          disabled={disabled || !field.editable}
          onChange={(event) => onChange(event.target.value)}
        />
      );
  }
}

interface FieldRowProps {
  field: ConfigField;
  value: unknown;
  error?: string;
  disabled: boolean;
  onChange: (value: unknown) => void;
}

function ConfigFieldRow({ field, value, error, disabled, onChange }: FieldRowProps) {
  const readOnly = !field.editable || field.type === 'readonly';
  return (
    <div
      className={`config-field ${readOnly ? 'config-field-readonly' : ''}`}
      id={`config-field-${field.key}`}
    >
      <div className="config-field-main">
        <div className="config-field-head">
          <div className="config-field-label">
            {field.label}
            {field.risk ? (
              <Tag color="red" icon={<ExclamationCircleOutlined />} className="config-risk-tag">
                高风险
              </Tag>
            ) : null}
            {readOnly ? <Tag>只读</Tag> : null}
          </div>
          <Space size={4} wrap className="config-field-badges">
            {sourceTag(field)}
            {applyTag(field)}
            {field.type === 'secret' ? (
              <Tag color={field.configured ? 'green' : 'default'}>
                {field.configured ? '已配置' : '未配置'}
              </Tag>
            ) : null}
          </Space>
        </div>
        <div className="config-field-key">{field.key}</div>
        {field.help ? <div className="config-field-help">{field.help}</div> : null}
      </div>
      <div className="config-field-control">
        {readOnly ? (
          <div className="config-readonly-value">{displayValue(field)}</div>
        ) : (
          <FieldControl field={field} value={value} onChange={onChange} disabled={disabled} />
        )}
        {field.pending ? (
          <div className="config-field-help">
            <Tag color="orange">待重启</Tag>
            {field.type === 'secret' ? '新密钥尚未生效' : <>当前运行值 {displayValue({ ...field, value: field.effective })}</>}
          </div>
        ) : null}
        {error ? <div className="config-field-error">{error}</div> : null}
      </div>
    </div>
  );
}

export default function ConfigPanel() {
  const { message } = App.useApp();
  const [config, setConfig] = useState<RuntimeConfig | null>(null);
  const [draft, setDraft] = useState<DraftMap>({});
  const [initial, setInitial] = useState<DraftMap>({});
  const [rawConfig, setRawConfig] = useState<JsonRecord | null>(null);
  const [rawError, setRawError] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [saveError, setSaveError] = useState<string | null>(null);
  const [saving, setSaving] = useState(false);
  const [fieldErrors, setFieldErrors] = useState<Record<string, string>>({});
  const [lastSave, setLastSave] = useState<ConfigUpdateResult | null>(null);

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    setSaveError(null);
    setRawError(null);
    const [configResult, systemResult] = await Promise.allSettled([api.config(), api.system()]);

    if (configResult.status === 'fulfilled') {
      const next = configResult.value;
      const nextDraft = buildDraft(next.fields);
      setConfig(next);
      setDraft(nextDraft);
      setInitial(nextDraft);
      setFieldErrors({});
    } else {
      setError(getErrorMessage(configResult.reason));
    }

    if (systemResult.status === 'fulfilled') {
      setRawConfig(systemResult.value.config ?? null);
    } else {
      setRawError(getErrorMessage(systemResult.reason));
    }

    setLoading(false);
  }, []);

  useEffect(() => {
    void load();
  }, [load]);

  const changedFields = useMemo(() => {
    if (!config) return [];
    return config.fields.filter(
      (field) => field.editable && field.type !== 'readonly' && isChanged(field, draft[field.key], initial[field.key]),
    );
  }, [config, draft, initial]);

  const orderedSections = useMemo(() => {
    const order = new Map(SECTION_ORDER.map((section, index) => [section, index]));
    return [...(config?.sections ?? [])].sort(
      (a, b) => (order.get(a) ?? Number.MAX_SAFE_INTEGER) - (order.get(b) ?? Number.MAX_SAFE_INTEGER),
    );
  }, [config]);

  const restartDirtyCount = changedFields.filter((field) => field.apply === 'restart').length;

  const labelFor = useCallback(
    (key: string) => config?.fields.find((field) => field.key === key)?.label ?? key,
    [config],
  );

  const setDraftValue = (key: string, value: unknown) => {
    setDraft((current) => ({ ...current, [key]: value }));
    setSaveError(null);
    setFieldErrors((current) => {
      if (!current[key]) return current;
      const next = { ...current };
      delete next[key];
      return next;
    });
    setLastSave(null);
  };

  const discard = () => {
    setDraft({ ...initial });
    setFieldErrors({});
    setLastSave(null);
  };

  const save = async () => {
    if (!config) return;
    const errors: Record<string, string> = {};
    const updates: Record<string, unknown> = {};
    for (const field of changedFields) {
      const fieldError = validateDraft(field, draft[field.key]);
      if (fieldError) {
        errors[field.key] = fieldError;
      } else {
        updates[field.key] = draftToPayload(field, draft[field.key]);
      }
    }
    if (Object.keys(errors).length) {
      setFieldErrors(errors);
      void message.error(`请修正 ${Object.keys(errors).length} 个字段后再保存`);
      const firstKey = Object.keys(errors)[0];
      window.setTimeout(() => {
        document.getElementById(`config-field-${firstKey}`)?.scrollIntoView({
          behavior: 'smooth',
          block: 'center',
        });
      }, 0);
      return;
    }
    if (!Object.keys(updates).length) {
      void message.warning('没有需要保存的更改。');
      return;
    }
    setSaving(true);
    setSaveError(null);
    setLastSave(null);
    try {
      const result = await api.updateConfig(updates, config?.version);
      setSaveError(null);
      setLastSave(result);
      if (!result.auditRecorded) void message.warning('配置已保存，但未确认审计记录。请检查审计日志。', 12);
      void message.success(
        result.restartRequired.length
          ? '配置已保存，部分字段需要重启后生效'
          : '配置已保存并立即生效',
      );
      await load();
    } catch (err) {
      setSaveError(getErrorMessage(err));
    } finally {
      setSaving(false);
    }
  };

  if (!config && loading) {
    return (
      <Card className="panel-card">
        <Skeleton active paragraph={{ rows: 10 }} />
      </Card>
    );
  }

  if (!config) {
    return (
      <Card className="panel-card">
        <Alert
          type="error"
          showIcon
          message="无法加载系统配置"
          description={error ?? '配置接口未返回数据。'}
          action={
            <Button size="small" icon={<ReloadOutlined />} onClick={() => void load()}>
              重试
            </Button>
          }
        />
      </Card>
    );
  }

  return (
    <div className={`settings-section config-panel ${changedFields.length ? 'config-panel-dirty' : ''}`}>
      <div className="config-toolbar">
        <Space wrap split={<span className="footer-dot">·</span>} size={8}>
          <span>配置版本 {config.version ?? '—'}</span>
          <span>采集时间 {formatDateTime(config.generatedAt)}</span>
          {config.overridesPath ? (
            <Tooltip title="仅白名单字段会写入该覆盖文件；部署 config.yaml 保持不变。">
              <span>
                运行时覆盖：<Typography.Text code>{config.overridesPath}</Typography.Text>
              </span>
            </Tooltip>
          ) : null}
        </Space>
        <Button
          icon={<ReloadOutlined />}
          loading={loading}
          onClick={() => {
            setLastSave(null);
            void load();
          }}
        >
          刷新配置
        </Button>
      </div>

      {error && config ? (
        <Alert
          type="error"
          showIcon
          className="settings-alert"
          message="刷新配置失败，当前显示上次成功获取的配置"
          description={error}
          action={
            <Button size="small" onClick={() => void load()}>
              重试
            </Button>
          }
        />
      ) : null}

      {saveError ? (
        <Alert
          type="error"
          showIcon
          closable
          className="settings-alert"
          message="保存配置失败"
          description={saveError}
          onClose={() => setSaveError(null)}
        />
      ) : null}

      {config.fields.some((field) => field.pending) ? (
        <Alert
          type="warning"
          showIcon
          className="settings-alert"
          message="已保存的配置与当前运行值不同"
          description={<>待重启生效的字段为 {config.fields.filter((field) => field.pending).map((field) => field.label).join('、')}。输入框显示已保存值，重启后请刷新核对。</>}
        />
      ) : null}

      {lastSave ? (
        <Alert
          type={lastSave.restartRequired.length ? 'warning' : 'success'}
          showIcon
          closable
          className="settings-alert config-save-result"
          onClose={() => setLastSave(null)}
          message={
            lastSave.restartRequired.length
              ? '配置已保存，部分字段需要重启 daemon 后生效'
              : '配置已保存并立即生效'
          }
          description={
            <div className="config-save-description">
              <div>
                已保存 {lastSave.updated.length} 项：
                {lastSave.updated.map(labelFor).join('、') || '—'}
              </div>
              {lastSave.restartRequired.length ? (
                <>
                  <div>重启后生效：{lastSave.restartRequired.map(labelFor).join('、')}</div>
                  <div>请按部署方式重启守护进程。</div>
                </>
              ) : (
                <div>所有更改均已应用到当前进程。</div>
              )}
            </div>
          }
        />
      ) : null}

      {orderedSections.map((section) => {
        const fields = config.fields.filter((field) => field.section === section);
        if (!fields.length) return null;
        return (
          <Card
            key={section}
            className="panel-card config-section-card"
            title={
              <span className="config-section-title">
                <span className="config-section-icon">{sectionIcon(section)}</span>
                {section}
                <Tag className="config-section-count">{fields.length} 项</Tag>
              </span>
            }
          >
            {section === '外部提炼' && (
              <Alert type="info" showIcon message="当前控制台未接入独立提炼执行器。此处仅展示 daemon 配置，执行器使用自己的配置文件。" />
            )}
            <div className="config-field-list">
              {fields.map((field) => (
                <ConfigFieldRow
                  key={field.key}
                  field={field}
                  value={draft[field.key]}
                  error={fieldErrors[field.key]}
                  disabled={saving || section === '外部提炼'}
                  onChange={(value) => setDraftValue(field.key, value)}
                />
              ))}
            </div>
          </Card>
        );
      })}

      {!config.fields.length ? (
        <Card className="panel-card">
          <Empty description="没有可编辑的配置项" />
        </Card>
      ) : null}

      <Card className="panel-card" title="原始脱敏配置（只读）">
        <Collapse
          items={[
            {
              key: 'raw-config',
              label: '展开查看原始脱敏配置',
              children: rawConfig ? (
                <JsonBlock value={rawConfig} maxHeight={480} />
              ) : (
                <Empty
                  image={Empty.PRESENTED_IMAGE_SIMPLE}
                  description={rawError ?? '系统接口未返回脱敏配置'}
                />
              ),
            },
          ]}
        />
      </Card>

      {changedFields.length ? (
        <div className="config-save-bar">
          <div className="config-save-info">
            <strong>{changedFields.length} 项未保存</strong>
            <span>
              {restartDirtyCount
                ? `其中 ${restartDirtyCount} 项需要重启 daemon 后生效`
                : '保存后立即生效'}
            </span>
          </div>
          <Space wrap>
            <Button onClick={discard} disabled={saving}>
              放弃更改
            </Button>
            <Button type="primary" loading={saving} onClick={() => void save()}>
              保存更改
            </Button>
          </Space>
        </div>
      ) : null}
    </div>
  );
}
