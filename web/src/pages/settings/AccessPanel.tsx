import {
  Alert,
  App,
  Button,
  Card,
  Checkbox,
  Form,
  Input,
  Space,
  Typography,
} from 'antd';
import { useEffect, useState } from 'react';
import { api, getErrorMessage, isLockoutError } from '../../api';
import type { AdminSettings } from '../../types';
import { parseMultiline } from '../../utils';

interface AccessPanelProps {
  settings: AdminSettings;
  onSaved: () => Promise<void>;
}

interface AccessFormValues {
  allow: string;
  deny: string;
  proxies: string;
}

export default function AccessPanel({ settings, onSaved }: AccessPanelProps) {
  const { message } = App.useApp();
  const [form] = Form.useForm<AccessFormValues>();
  const [confirmLockout, setConfirmLockout] = useState(false);
  const [lockoutRequired, setLockoutRequired] = useState(false);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    form.setFieldsValue({
      allow: settings.access.allowCidrs.join('\n'),
      deny: settings.access.denyCidrs.join('\n'),
      proxies: settings.access.trustedProxies.join('\n'),
    });
  }, [settings, form]);

  const applyServerValues = () => {
    form.setFieldsValue({
      allow: settings.access.allowCidrs.join('\n'),
      deny: settings.access.denyCidrs.join('\n'),
      proxies: settings.access.trustedProxies.join('\n'),
    });
    setConfirmLockout(false);
    setLockoutRequired(false);
    setError(null);
  };

  const handleSave = async (values: AccessFormValues) => {
    setSaving(true);
    setError(null);
    try {
      await api.updateAccess({
        allow_cidrs: parseMultiline(values.allow),
        deny_cidrs: parseMultiline(values.deny),
        trusted_proxies: parseMultiline(values.proxies),
        ...(confirmLockout ? { confirm_lockout: true } : {}),
      });
      void message.success('访问规则已保存并立即生效');
      setLockoutRequired(false);
      setConfirmLockout(false);
      await onSaved();
    } catch (err) {
      const lockedOut = isLockoutError(err);
      setLockoutRequired(lockedOut);
      setError(
        lockedOut
          ? '保存被拒绝：新规则会屏蔽当前管理 IP。请确认风险后勾选确认框，再提交一次。'
          : getErrorMessage(err),
      );
    } finally {
      setSaving(false);
    }
  };

  return (
    <div className="settings-section">
      <Card className="panel-card" title="IP 访问控制">
        <Alert
          type="info"
          showIcon
          className="settings-alert"
          message="deny 优先，allow 为空表示不限制"
          description="支持 IPv4 / IPv6 CIDR。trusted_proxies 用于在反向代理后正确识别真实客户端 IP；仅填写可信代理地址。"
        />
        {lockoutRequired ? (
          <Alert
            type="error"
            showIcon
            className="settings-alert"
            message="需要显式确认可能被锁定的修改"
            description={
              <>
                {error ? <div>{error}</div> : null}
                <div>
                  服务端检测到新规则可能屏蔽当前请求 IP。确认你仍可通过本机或其他已授权路径访问管理端后，勾选下方确认框再保存。
                </div>
              </>
            }
          />
        ) : null}
        {error && !lockoutRequired ? (
          <Alert
            type="error"
            showIcon
            closable
            className="settings-alert"
            message="保存访问规则失败"
            description={error}
            onClose={() => setError(null)}
          />
        ) : null}

        <Form<AccessFormValues>
          form={form}
          layout="vertical"
          onFinish={(values) => void handleSave(values)}
          disabled={saving}
        >
          <div className="settings-form-grid">
            <Form.Item
              name="allow"
              label="允许的 CIDR（allow_cidrs）"
              extra="每行一个，例如 127.0.0.1/32 或 192.168.30.0/24。留空表示不限制来源。"
            >
              <Input.TextArea
                className="mono-input"
                autoSize={{ minRows: 5, maxRows: 12 }}
                placeholder={'127.0.0.1/32\n::1/128'}
                spellCheck={false}
              />
            </Form.Item>
            <Form.Item
              name="deny"
              label="拒绝的 CIDR（deny_cidrs）"
              extra="deny 优先于 allow。每行一个，例如 0.0.0.0/0。"
            >
              <Input.TextArea
                className="mono-input"
                autoSize={{ minRows: 5, maxRows: 12 }}
                placeholder="0.0.0.0/0"
                spellCheck={false}
              />
            </Form.Item>
          </div>
          <Form.Item
            name="proxies"
            label="可信代理（trusted_proxies）"
            extra="每行一个代理 CIDR。只有来自这些地址的请求才会被信任其转发头。"
          >
            <Input.TextArea
              className="mono-input"
              autoSize={{ minRows: 3, maxRows: 8 }}
              placeholder={'127.0.0.1/32\n10.0.0.0/8'}
              spellCheck={false}
            />
          </Form.Item>

          <div className="lockout-confirm">
            <Checkbox
              checked={confirmLockout}
              onChange={(event) => setConfirmLockout(event.target.checked)}
            >
              我确认新规则可能屏蔽当前管理 IP，并同意提交{' '}
              <Typography.Text code>confirm_lockout=true</Typography.Text>
            </Checkbox>
            <Typography.Paragraph type="secondary" className="field-hint">
              仅在确认仍可通过本机 CLI（
              <Typography.Text code>./scripts/amr-admin web access</Typography.Text>
              ）恢复访问时勾选。
            </Typography.Paragraph>
          </div>

          <Space wrap>
            <Button type="primary" htmlType="submit" loading={saving}>
              保存访问规则
            </Button>
            <Button onClick={applyServerValues} disabled={saving}>
              恢复当前配置
            </Button>
          </Space>
        </Form>
      </Card>

      <Card className="panel-card" size="small" title="当前生效规则">
        <div className="rule-summary">
          <div>
            <div className="field-label">allow_cidrs</div>
            {settings.access.allowCidrs.length ? (
              <Space wrap size={[4, 4]}>
                {settings.access.allowCidrs.map((cidr) => (
                  <Typography.Text code key={cidr}>
                    {cidr}
                  </Typography.Text>
                ))}
              </Space>
            ) : (
              <Typography.Text type="secondary">空（不限制来源）</Typography.Text>
            )}
          </div>
          <div>
            <div className="field-label">deny_cidrs</div>
            {settings.access.denyCidrs.length ? (
              <Space wrap size={[4, 4]}>
                {settings.access.denyCidrs.map((cidr) => (
                  <Typography.Text code key={cidr}>
                    {cidr}
                  </Typography.Text>
                ))}
              </Space>
            ) : (
              <Typography.Text type="secondary">空</Typography.Text>
            )}
          </div>
          <div>
            <div className="field-label">trusted_proxies</div>
            {settings.access.trustedProxies.length ? (
              <Space wrap size={[4, 4]}>
                {settings.access.trustedProxies.map((cidr) => (
                  <Typography.Text code key={cidr}>
                    {cidr}
                  </Typography.Text>
                ))}
              </Space>
            ) : (
              <Typography.Text type="secondary">空</Typography.Text>
            )}
          </div>
        </div>
      </Card>
    </div>
  );
}
