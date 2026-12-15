import {
  CloudUploadOutlined,
  DatabaseOutlined,
  LockOutlined,
  SafetyCertificateOutlined,
} from '@ant-design/icons';
import { Alert, Button, Form, Input, Spin, Tag, Typography } from 'antd';
import { useEffect, useState } from 'react';
import { Navigate, useLocation, useNavigate } from 'react-router-dom';
import { ApiError, api, getErrorMessage } from '../api';
import { useAuth } from '../auth';
import LoadingScreen from '../components/LoadingScreen';

interface LoginFormValues {
  password: string;
}

interface LoginLocationState {
  from?: string;
  expired?: boolean;
}

type HealthState = 'checking' | 'online' | 'offline';

function loginErrorMessage(error: unknown): string {
  if (error instanceof ApiError) {
    if (error.status === 0) return error.message;
    if (error.status === 401) return '密码错误，或当前 IP 不在允许范围内。';
    if (error.status === 403) return '访问被拒绝：当前 IP 可能不在允许列表中。';
    if (error.status === 429) return '登录失败次数过多，已触发 IP 限速，请稍后再试。';
    if (error.status === 400) return error.message;
    return error.message;
  }
  return getErrorMessage(error);
}

export default function Login() {
  const { ready, authenticated, sessionExpired, login } = useAuth();
  const navigate = useNavigate();
  const location = useLocation();
  const state = (location.state ?? null) as LoginLocationState | null;
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [health, setHealth] = useState<HealthState>('checking');

  const target = state?.from && state.from !== '/login' ? state.from : '/';

  useEffect(() => {
    let cancelled = false;
    api
      .health()
      .then(() => {
        if (!cancelled) setHealth('online');
      })
      .catch(() => {
        if (!cancelled) setHealth('offline');
      });
    return () => {
      cancelled = true;
    };
  }, []);

  if (!ready) {
    return <LoadingScreen label="正在验证管理会话…" />;
  }
  if (authenticated) {
    return <Navigate to={target} replace />;
  }

  const handleFinish = async (values: LoginFormValues) => {
    setSubmitting(true);
    setError(null);
    try {
      await login(values.password);
      navigate(target, { replace: true });
    } catch (err) {
      setError(loginErrorMessage(err));
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <div className="login-page">
      <div className="login-card">
        <aside className="login-brand-panel">
          <div>
            <div className="login-logo">
              <DatabaseOutlined />
            </div>
            <div className="login-brand-name">AMR</div>
            <div className="login-brand-sub">AI Memory Runtime</div>
            <Typography.Title level={2} className="login-brand-headline">
              管理控制台
            </Typography.Title>
            <ul className="login-features">
              <li>
                <SafetyCertificateOutlined />
                <span>单管理员账号 · HttpOnly 会话与 CSRF 防护</span>
              </li>
              <li>
                <DatabaseOutlined />
                <span>记忆治理 · CAS 版本控制与软删除</span>
              </li>
              <li>
                <CloudUploadOutlined />
                <span>投影队列 · 死信重放与审计追溯</span>
              </li>
            </ul>
          </div>
          <div className="login-brand-foot">
            <SafetyCertificateOutlined />
            <span>所有管理操作均写入审计日志</span>
          </div>
        </aside>

        <section className="login-form-panel">
          <div className="login-form-inner">
            <div className="login-mobile-brand">
              <div className="login-logo small">
                <DatabaseOutlined />
              </div>
              <span>AMR 管理控制台</span>
            </div>

            <Typography.Title level={2} className="login-title">
              管理员登录
            </Typography.Title>
            <Typography.Paragraph type="secondary" className="login-subtitle">
              输入管理密码以进入 AMR 控制台。控制台只通过 admin UDS 访问守护进程。
            </Typography.Paragraph>

            {sessionExpired || state?.expired ? (
              <Alert
                type="warning"
                showIcon
                closable
                className="login-alert"
                message="会话已过期"
                description={
                  state?.from
                    ? '出于安全原因需要重新认证；登录后将返回原页面。'
                    : '出于安全原因需要重新认证，请重新输入管理密码。'
                }
              />
            ) : null}

            {error ? (
              <Alert
                type="error"
                showIcon
                closable
                className="login-alert"
                message="登录失败"
                description={error}
                onClose={() => setError(null)}
              />
            ) : null}

            <Form<LoginFormValues>
              layout="vertical"
              size="large"
              requiredMark={false}
              onFinish={(values) => void handleFinish(values)}
            >
              <Form.Item
                name="password"
                label="管理密码"
                rules={[{ required: true, message: '请输入管理密码' }]}
              >
                <Input.Password
                  prefix={<LockOutlined className="input-prefix" />}
                  placeholder="请输入管理密码"
                  autoComplete="current-password"
                  autoFocus
                  disabled={submitting}
                />
              </Form.Item>
              <Form.Item className="login-submit-item">
                <Button
                  type="primary"
                  htmlType="submit"
                  block
                  size="large"
                  loading={submitting}
                >
                  登录
                </Button>
              </Form.Item>
            </Form>

            <div className="login-meta">
              <span>登录失败受 IP 限速保护（默认 5 次 / 5 分钟）。</span>
              <span className="login-health">
                {health === 'checking' ? (
                  <>
                    <Spin size="small" /> <span>正在检测管理服务…</span>
                  </>
                ) : health === 'online' ? (
                  <Tag color="green">管理服务在线</Tag>
                ) : (
                  <Tag color="red">管理服务不可达</Tag>
                )}
              </span>
            </div>
          </div>
          <div className="login-footer">AMR 管理控制台 · 仅限授权运维人员访问</div>
        </section>
      </div>
    </div>
  );
}
