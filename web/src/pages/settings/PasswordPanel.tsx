import { KeyOutlined } from '@ant-design/icons';
import {
  Alert,
  App,
  Button,
  Card,
  Form,
  Input,
  Typography,
} from 'antd';
import { useState } from 'react';
import { api, getErrorMessage } from '../../api';

interface PasswordFormValues {
  current_password: string;
  new_password: string;
  confirm_password: string;
}

export default function PasswordPanel() {
  const { message } = App.useApp();
  const [form] = Form.useForm<PasswordFormValues>();
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const handleSubmit = async (values: PasswordFormValues) => {
    setSaving(true);
    setError(null);
    try {
      await api.changePassword({
        current_password: values.current_password,
        new_password: values.new_password,
      });
      void message.success('管理密码已更新');
      form.resetFields();
    } catch (err) {
      setError(getErrorMessage(err));
    } finally {
      setSaving(false);
    }
  };

  return (
    <div className="settings-section">
      <Card className="panel-card settings-narrow" title="修改管理密码">
        <Alert
          type="info"
          showIcon
          className="settings-alert"
          message="密码使用 scrypt 哈希存储，不会回显"
          description="新密码至少 12 个字符。修改密码不会在浏览器本地保存任何凭据；当前会话是否失效由服务端策略决定。"
        />
        {error ? (
          <Alert
            type="error"
            showIcon
            closable
            className="settings-alert"
            message="密码修改失败"
            description={error}
            onClose={() => setError(null)}
          />
        ) : null}

        <Form<PasswordFormValues>
          form={form}
          layout="vertical"
          requiredMark
          autoComplete="off"
          onFinish={(values) => void handleSubmit(values)}
          disabled={saving}
        >
          <Form.Item
            name="current_password"
            label="当前密码"
            rules={[{ required: true, message: '请输入当前密码' }]}
          >
            <Input.Password
              prefix={<KeyOutlined />}
              autoComplete="current-password"
              placeholder="当前管理密码"
            />
          </Form.Item>
          <Form.Item
            name="new_password"
            label="新密码"
            rules={[
              { required: true, message: '请输入新密码' },
              { min: 12, message: '新密码至少需要 12 个字符' },
              {
                validator: (_, value: string) =>
                  value && value === form.getFieldValue('current_password')
                    ? Promise.reject(new Error('新密码不能与当前密码相同'))
                    : Promise.resolve(),
              },
            ]}
          >
            <Input.Password
              prefix={<KeyOutlined />}
              autoComplete="new-password"
              placeholder="至少 12 个字符"
            />
          </Form.Item>
          <Form.Item
            name="confirm_password"
            label="确认新密码"
            dependencies={['new_password']}
            rules={[
              { required: true, message: '请再次输入新密码' },
              ({ getFieldValue }) => ({
                validator: (_, value: string) =>
                  !value || getFieldValue('new_password') === value
                    ? Promise.resolve()
                    : Promise.reject(new Error('两次输入的新密码不一致')),
              }),
            ]}
          >
            <Input.Password
              prefix={<KeyOutlined />}
              autoComplete="new-password"
              placeholder="再次输入新密码"
            />
          </Form.Item>
          <Form.Item>
            <Button type="primary" htmlType="submit" loading={saving}>
              更新密码
            </Button>
          </Form.Item>
        </Form>

        <Typography.Paragraph type="secondary" className="field-hint">
          如果忘记密码，请在管理端主机使用 CLI 重置：
          <Typography.Text code>./scripts/amr-admin web passwd</Typography.Text>
        </Typography.Paragraph>
      </Card>
    </div>
  );
}
