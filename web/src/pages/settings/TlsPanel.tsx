import {
  LockOutlined,
  ReloadOutlined,
  UploadOutlined,
} from '@ant-design/icons';
import {
  Alert,
  App,
  Button,
  Card,
  Checkbox,
  Descriptions,
  Divider,
  Skeleton,
  Space,
  Switch,
  Tag,
  Typography,
  Upload,
} from 'antd';
import type { UploadFile } from 'antd/es/upload/interface';
import { useCallback, useEffect, useState } from 'react';
import { api, getErrorMessage } from '../../api';
import type { AdminSettings, CertInfo } from '../../types';
import { formatDateTime } from '../../utils';

interface TlsPanelProps {
  settings: AdminSettings;
  onReloadSettings: () => Promise<void>;
}

export default function TlsPanel({ settings, onReloadSettings }: TlsPanelProps) {
  const { message } = App.useApp();
  const [cert, setCert] = useState<CertInfo | null>(null);
  const [certLoading, setCertLoading] = useState(true);
  const [certError, setCertError] = useState<string | null>(null);
  const [certFiles, setCertFiles] = useState<UploadFile[]>([]);
  const [keyFiles, setKeyFiles] = useState<UploadFile[]>([]);
  const [caFiles, setCaFiles] = useState<UploadFile[]>([]);
  const [requireClientCert, setRequireClientCert] = useState(settings.tls.requireClientCert);
  const [confirmed, setConfirmed] = useState(false);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [restartRequired, setRestartRequired] = useState(false);

  const loadCert = useCallback(async () => {
    setCertLoading(true);
    setCertError(null);
    try {
      setCert(await api.cert());
    } catch (err) {
      setCertError(getErrorMessage(err));
    } finally {
      setCertLoading(false);
    }
  }, []);

  useEffect(() => {
    void loadCert();
  }, [loadCert]);

  useEffect(() => {
    setRequireClientCert(settings.tls.requireClientCert);
  }, [settings]);

  const readFile = async (files: UploadFile[]): Promise<string | undefined> => {
    const file = files[0]?.originFileObj;
    if (!file) return undefined;
    return file.text();
  };

  const handleUpload = async () => {
    setError(null);
    if (!certFiles.length || !keyFiles.length) {
      setError('请选择服务器证书与私钥文件。');
      return;
    }
    setSaving(true);
    try {
      const certPem = await readFile(certFiles);
      const keyPem = await readFile(keyFiles);
      const caPem = await readFile(caFiles);
      if (!certPem?.trim() || !keyPem?.trim()) {
        setError('证书或私钥文件为空。');
        return;
      }
      const result = await api.updateTls({
        cert_pem: certPem,
        key_pem: keyPem,
        ...(caPem?.trim() ? { client_ca_pem: caPem } : {}),
        require_client_cert: requireClientCert,
      });
      setRestartRequired(Boolean(result.restart_required));
      void message.success('TLS 证书已更新');
      setCertFiles([]);
      setKeyFiles([]);
      setCaFiles([]);
      setConfirmed(false);
      await Promise.all([loadCert(), onReloadSettings()]);
    } catch (err) {
      setError(getErrorMessage(err));
    } finally {
      setSaving(false);
    }
  };

  const uploadDisabled =
    saving || !confirmed || certFiles.length === 0 || keyFiles.length === 0;

  return (
    <div className="settings-section">
      {restartRequired ? (
        <Alert
          type="warning"
          showIcon
          className="settings-alert"
          message="需要重启 amr-admin 才能生效"
          description="证书配置已保存，但管理端不会自动重启。请在维护窗口通过 compose 或 systemd 重启 amr-admin 服务。"
        />
      ) : null}

      <Card
        className="panel-card"
        title="当前证书"
        extra={
          <Button
            size="small"
            icon={<ReloadOutlined />}
            loading={certLoading}
            onClick={() => void loadCert()}
          >
            刷新
          </Button>
        }
      >
        <Space wrap className="settings-tags">
          <Tag color={settings.tls.enabled ? 'green' : 'default'}>
            TLS {settings.tls.enabled ? '已启用' : '未启用'}
          </Tag>
          <Tag color={settings.tls.configured ? 'green' : 'default'}>
            {settings.tls.configured ? '证书已配置' : '证书未配置'}
          </Tag>
          <Tag color={settings.tls.requireClientCert ? 'blue' : 'default'}>
            {settings.tls.requireClientCert ? '要求客户端证书' : '不要求客户端证书'}
          </Tag>
        </Space>

        {certLoading && !cert ? (
          <Skeleton active paragraph={{ rows: 5 }} />
        ) : certError ? (
          <Alert
            type="error"
            showIcon
            message="读取证书信息失败"
            description={certError}
            action={
              <Button size="small" onClick={() => void loadCert()}>
                重试
              </Button>
            }
          />
        ) : cert?.configured ? (
          <>
            {cert.isExpired ? (
              <Alert
                type="error"
                showIcon
                className="settings-alert"
                message="证书已过期"
                description="请立即上传新证书并重启 amr-admin；浏览器会拒绝过期证书。"
              />
            ) : cert.daysRemaining !== undefined && cert.daysRemaining <= 30 ? (
              <Alert
                type="warning"
                showIcon
                className="settings-alert"
                message={`证书将在 ${cert.daysRemaining} 天后过期`}
                description="建议在过期前替换证书。替换后需要重启 amr-admin 生效。"
              />
            ) : null}
            <Descriptions
              size="small"
              bordered
              column={{ xs: 1, sm: 1, md: 2 }}
              items={[
                {
                  key: 'subject',
                  label: 'Subject',
                  span: 2,
                  children: <span className="break-all">{cert.subject ?? '—'}</span>,
                },
                {
                  key: 'issuer',
                  label: 'Issuer',
                  span: 2,
                  children: <span className="break-all">{cert.issuer ?? '—'}</span>,
                },
                {
                  key: 'not_before',
                  label: '生效时间',
                  children: formatDateTime(cert.notBefore),
                },
                {
                  key: 'not_after',
                  label: '过期时间',
                  children: (
                    <Space wrap size={6}>
                      <span>{formatDateTime(cert.notAfter)}</span>
                      {cert.daysRemaining !== undefined ? (
                        <Tag color={cert.daysRemaining <= 30 ? 'orange' : 'green'}>
                          剩余 {cert.daysRemaining} 天
                        </Tag>
                      ) : null}
                    </Space>
                  ),
                },
                {
                  key: 'san',
                  label: 'SAN',
                  span: 2,
                  children: cert.san.length ? (
                    <Space wrap size={[4, 4]}>
                      {cert.san.map((name) => (
                        <Tag key={name}>{name}</Tag>
                      ))}
                    </Space>
                  ) : (
                    '—'
                  ),
                },
                {
                  key: 'fingerprint',
                  label: 'SHA-256 指纹',
                  span: 2,
                  children: (
                    <Typography.Text code className="break-all">
                      {cert.fingerprintSha256 ?? '—'}
                    </Typography.Text>
                  ),
                },
                {
                  key: 'serial',
                  label: '序列号',
                  span: 2,
                  children: (
                    <Typography.Text code className="break-all">
                      {cert.serialNumber ?? '—'}
                    </Typography.Text>
                  ),
                },
              ]}
            />
          </>
        ) : (
          <Alert
            type="info"
            showIcon
            message="未配置 TLS 证书"
            description="当前管理端以 HTTP 模式运行。上传服务器证书与私钥后，重启 amr-admin 才能启用 HTTPS。"
          />
        )}
      </Card>

      <Card className="panel-card" title="替换证书">
        <Alert
          type="warning"
          showIcon
          className="settings-alert"
          message="私钥不会被显示或写入浏览器存储"
          description="文件仅在提交时读入内存并发送给管理端；页面不会回显私钥内容，也不会在控制台打印。上传后需要重启 amr-admin 生效，管理端不会自动重启。"
        />
        {error ? (
          <Alert
            type="error"
            showIcon
            closable
            className="settings-alert"
            message="证书更新失败"
            description={error}
            onClose={() => setError(null)}
          />
        ) : null}

        <div className="tls-upload-grid">
          <div>
            <div className="field-label">
              服务器证书（PEM / CRT）<span className="required-mark">*</span>
            </div>
            <Upload
              accept=".pem,.crt,.cer"
              maxCount={1}
              fileList={certFiles}
              beforeUpload={() => false}
              onChange={({ fileList }) => setCertFiles(fileList)}
              onRemove={() => setCertFiles([])}
              disabled={saving}
            >
              <Button icon={<UploadOutlined />} disabled={saving}>
                选择证书文件
              </Button>
            </Upload>
            <Typography.Text type="secondary" className="field-hint">
              可包含中间证书链。
            </Typography.Text>
          </div>
          <div>
            <div className="field-label">
              私钥（PEM / KEY）<span className="required-mark">*</span>
            </div>
            <Upload
              accept=".pem,.key"
              maxCount={1}
              fileList={keyFiles}
              beforeUpload={() => false}
              onChange={({ fileList }) => setKeyFiles(fileList)}
              onRemove={() => setKeyFiles([])}
              disabled={saving}
            >
              <Button icon={<LockOutlined />} disabled={saving}>
                选择私钥文件
              </Button>
            </Upload>
            <Typography.Text type="secondary" className="field-hint">
              必须与证书公钥匹配。
            </Typography.Text>
          </div>
          <div>
            <div className="field-label">客户端 CA（可选）</div>
            <Upload
              accept=".pem,.crt,.cer"
              maxCount={1}
              fileList={caFiles}
              beforeUpload={() => false}
              onChange={({ fileList }) => setCaFiles(fileList)}
              onRemove={() => setCaFiles([])}
              disabled={saving}
            >
              <Button icon={<UploadOutlined />} disabled={saving}>
                选择 CA 文件
              </Button>
            </Upload>
            <Typography.Text type="secondary" className="field-hint">
              启用双向 TLS 时用于校验客户端证书。
            </Typography.Text>
          </div>
        </div>

        <Divider />
        <div className="switch-row">
          <div>
            <div className="field-label">要求客户端证书（mTLS）</div>
            <Typography.Text type="secondary">
              开启后，未提供有效客户端证书的连接将无法访问管理端。
              {requireClientCert && !settings.tls.clientCaFile && !caFiles.length
                ? ' 当前未检测到客户端 CA，请同时上传 CA 文件。'
                : ''}
              {' '}该开关随本次证书上传一起生效。
            </Typography.Text>
          </div>
          <Switch
            checked={requireClientCert}
            onChange={setRequireClientCert}
            disabled={saving}
          />
        </div>

        <div className="lockout-confirm">
          <Checkbox checked={confirmed} onChange={(event) => setConfirmed(event.target.checked)}>
            我确认替换现有 TLS 证书；理解需要重启 amr-admin 后生效，且不会自动重启。
          </Checkbox>
        </div>

        <Space wrap>
          <Button
            type="primary"
            icon={<UploadOutlined />}
            loading={saving}
            disabled={uploadDisabled}
            onClick={() => void handleUpload()}
          >
            上传并应用
          </Button>
          <Button
            disabled={saving}
            onClick={() => {
              setCertFiles([]);
              setKeyFiles([]);
              setCaFiles([]);
              setConfirmed(false);
              setError(null);
            }}
          >
            清空选择
          </Button>
        </Space>
        {!certFiles.length || !keyFiles.length ? (
          <Typography.Paragraph type="secondary" className="field-hint">
            需要同时选择证书和私钥后才能上传。
          </Typography.Paragraph>
        ) : null}
      </Card>
    </div>
  );
}
