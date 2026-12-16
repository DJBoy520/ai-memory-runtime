import {
  CloudServerOutlined,
  KeyOutlined,
  LockOutlined,
  ReloadOutlined,
  SafetyCertificateOutlined,
  SlidersOutlined,
} from '@ant-design/icons';
import {
  Alert,
  Button,
  Card,
  Skeleton,
  Tabs,
  Typography,
} from 'antd';
import { useCallback, useEffect, useState } from 'react';
import { api, getErrorMessage } from '../api';
import PageHeader from '../components/PageHeader';
import type { AdminSettings } from '../types';
import AccessPanel from './settings/AccessPanel';
import ConfigPanel from './settings/ConfigPanel';
import PasswordPanel from './settings/PasswordPanel';
import SystemPanel from './settings/SystemPanel';
import TlsPanel from './settings/TlsPanel';

export default function Settings() {
  const [settings, setSettings] = useState<AdminSettings | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const loadSettings = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      setSettings(await api.settings());
    } catch (err) {
      setError(getErrorMessage(err));
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void loadSettings();
  }, [loadSettings]);

  return (
    <div className="page">
      <PageHeader
        title="设置"
        description="管理端自身的安全与运行配置。证书、访问列表与密码不会写入 daemon 配置。"
        extra={
          <Button icon={<ReloadOutlined />} loading={loading} onClick={() => void loadSettings()}>
            刷新设置
          </Button>
        }
      />

      {error && settings ? (
        <Alert
          type="error"
          showIcon
          className="page-alert"
          message="刷新设置失败，当前显示上次成功获取的配置"
          description={error}
        />
      ) : null}

      {!settings && loading ? (
        <Card className="panel-card">
          <Skeleton active paragraph={{ rows: 8 }} />
        </Card>
      ) : !settings ? (
        <Card className="panel-card">
          <Alert
            type="error"
            showIcon
            message="无法加载管理端设置"
            description={error ?? '接口未返回配置。'}
            action={
              <Button size="small" onClick={() => void loadSettings()}>
                重试
              </Button>
            }
          />
        </Card>
      ) : (
        <>
          <div className="settings-meta">
            <Typography.Text type="secondary">
              会话有效期{' '}
              {settings.sessionTtlSeconds
                ? `${Math.round(settings.sessionTtlSeconds / 60)} 分钟`
                : '—'}
              {settings.passwordSet === false ? ' · 警告：尚未设置密码' : ''}
            </Typography.Text>
          </div>
          {settings.passwordSet === false ? (
            <Alert
              type="error"
              showIcon
              className="page-alert"
              message="管理端尚未设置密码"
              description="管理端在没有密码时 fail closed。请通过 CLI 设置密码后重新登录。"
            />
          ) : null}
          <Tabs
            className="settings-tabs"
            defaultActiveKey="access"
            items={[
              {
                key: 'access',
                label: (
                  <span>
                    <SafetyCertificateOutlined /> 访问控制
                  </span>
                ),
                children: <AccessPanel settings={settings} onSaved={loadSettings} />,
              },
              {
                key: 'tls',
                label: (
                  <span>
                    <LockOutlined /> TLS 证书
                  </span>
                ),
                children: <TlsPanel settings={settings} onReloadSettings={loadSettings} />,
              },
              {
                key: 'password',
                label: (
                  <span>
                    <KeyOutlined /> 修改密码
                  </span>
                ),
                children: <PasswordPanel />,
              },
              {
                key: 'config',
                label: (
                  <span>
                    <SlidersOutlined /> 系统配置
                  </span>
                ),
                children: <ConfigPanel />,
              },
              {
                key: 'system',
                label: (
                  <span>
                    <CloudServerOutlined /> 系统与模型
                  </span>
                ),
                children: <SystemPanel />,
              },
            ]}
          />
        </>
      )}
    </div>
  );
}
