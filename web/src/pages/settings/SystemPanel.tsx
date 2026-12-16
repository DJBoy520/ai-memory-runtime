import {
  CloudServerOutlined,
  PoweroffOutlined,
  ReloadOutlined,
  ThunderboltOutlined,
} from '@ant-design/icons';
import {
  Alert,
  Button,
  Card,
  Descriptions,
  Empty,
  Skeleton,
  Space,
  Table,
  Tag,
  Typography,
} from 'antd';
import type { ColumnsType } from 'antd/es/table';
import { useCallback, useEffect, useMemo, useState } from 'react';
import { useNavigate } from 'react-router-dom';
import { api, getErrorMessage } from '../../api';
import ConfirmAction from '../../components/ConfirmAction';
import { ModelStateTag, modelIsLoaded } from '../../components/StatusTag';
import type { CollectionInfo, SystemInfo } from '../../types';

type ModelAction = 'load' | 'unload';

export default function SystemPanel() {
  const navigate = useNavigate();
  const [system, setSystem] = useState<SystemInfo | null>(null);
  const [systemLoading, setSystemLoading] = useState(true);
  const [systemError, setSystemError] = useState<string | null>(null);
  const [collections, setCollections] = useState<CollectionInfo[] | null>(null);
  const [collectionsLoading, setCollectionsLoading] = useState(true);
  const [collectionsError, setCollectionsError] = useState<string | null>(null);
  const [modelAction, setModelAction] = useState<ModelAction | null>(null);

  const loadSystem = useCallback(async () => {
    setSystemLoading(true);
    setSystemError(null);
    try {
      setSystem(await api.system());
    } catch (err) {
      setSystemError(getErrorMessage(err));
    } finally {
      setSystemLoading(false);
    }
  }, []);

  const loadCollections = useCallback(async () => {
    setCollectionsLoading(true);
    setCollectionsError(null);
    try {
      setCollections(await api.collections());
    } catch (err) {
      setCollectionsError(getErrorMessage(err));
    } finally {
      setCollectionsLoading(false);
    }
  }, []);

  useEffect(() => {
    void loadSystem();
    void loadCollections();
  }, [loadSystem, loadCollections]);

  const mergedCollections = useMemo(() => {
    const map = new Map<string, CollectionInfo>();
    for (const name of system?.collections ?? []) map.set(name, { name });
    for (const item of collections ?? []) map.set(item.name, item);
    return Array.from(map.values()).sort((a, b) => a.name.localeCompare(b.name));
  }, [system, collections]);

  const loaded = modelIsLoaded(system?.model?.state);
  const busy = modelAction !== null;

  const columns: ColumnsType<CollectionInfo> = [
    {
      title: '集合',
      dataIndex: 'name',
      render: (value: string) => <Typography.Text code>{value}</Typography.Text>,
    },
    {
      title: '点数',
      dataIndex: 'pointsCount',
      width: 160,
      render: (value: number | undefined) =>
        value === undefined ? <span className="muted">—</span> : value.toLocaleString('zh-CN'),
    },
  ];

  return (
    <div className="settings-section">
      {systemError ? (
        <Alert
          type="error"
          showIcon
          className="settings-alert"
          message="读取系统信息失败"
          description={systemError}
          action={
            <Button size="small" onClick={() => void loadSystem()}>
              重试
            </Button>
          }
        />
      ) : null}

      <Card
        className="panel-card"
        title="模型显存控制"
        extra={
          <Button
            size="small"
            icon={<ReloadOutlined />}
            loading={systemLoading}
            onClick={() => void loadSystem()}
          >
            刷新
          </Button>
        }
      >
        {systemLoading && !system ? (
          <Skeleton active paragraph={{ rows: 4 }} />
        ) : system ? (
          <>
            <Descriptions
              size="small"
              bordered
              column={{ xs: 1, sm: 1, md: 2 }}
              items={[
                {
                  key: 'model_state',
                  label: '模型状态',
                  children: (
                    <Space wrap>
                      <ModelStateTag state={system.model?.state} ok={system.model?.ok} />
                      {system.model?.device ? <Tag>{system.model.device}</Tag> : null}
                    </Space>
                  ),
                },
                {
                  key: 'model_name',
                  label: '模型',
                  children: system.model?.name ?? '—',
                },
                {
                  key: 'version',
                  label: '版本',
                  children: system.version ?? '—',
                },
                {
                  key: 'db',
                  label: 'SQLite 路径',
                  children: (
                    <Typography.Text code className="break-all">
                      {system.dbPath ?? '—'}
                    </Typography.Text>
                  ),
                },
              ]}
            />
            <Alert
              type="info"
              showIcon
              className="settings-alert"
              message="模型加载/卸载会影响显存占用与推理延迟"
              description="操作会通过 admin RPC 立即执行并写入审计日志。卸载后首次检索可能需要等待模型重新加载。"
            />
            <Space wrap>
              <Button
                type="primary"
                icon={<ThunderboltOutlined />}
                disabled={loaded === true || busy}
                onClick={() => setModelAction('load')}
              >
                加载模型
              </Button>
              <Button
                icon={<PoweroffOutlined />}
                disabled={loaded === false || busy}
                onClick={() => setModelAction('unload')}
              >
                卸载模型
              </Button>
              {loaded === true ? <Tag color="green">模型已加载</Tag> : null}
              {loaded === false ? <Tag>模型未加载</Tag> : null}
            </Space>
          </>
        ) : (
          <Empty description="没有可用的系统信息" />
        )}
      </Card>

      <Card
        className="panel-card"
        title="兼容 Agent 白名单与集合"
        extra={
          <Space wrap>
            <Button size="small" onClick={() => navigate('/agents')}>
              Agent 访问
            </Button>
            <Button
              size="small"
              icon={<CloudServerOutlined />}
              loading={systemLoading || collectionsLoading}
              onClick={() => {
                void loadSystem();
                void loadCollections();
              }}
            >
              刷新
            </Button>
          </Space>
        }
      >
        <Alert
          type="info"
          showIcon
          className="settings-alert"
          message="日常 Agent 准入请使用 Agent 访问页面"
          description="这里的 allowed_agents / denied_agents 来自 daemon config.yaml，仅在 Agent 注册表缺失时作为兼容兜底。"
        />

        {system ? (
          <div className="agent-lists">
            <div>
              <div className="field-label">允许的 Agent（allowed_agents）</div>
              {system.allowedAgents.length ? (
                <Space wrap size={[4, 4]}>
                  {system.allowedAgents.map((agent) => (
                    <Tag color="blue" key={agent}>
                      {agent}
                    </Tag>
                  ))}
                </Space>
              ) : (
                <Typography.Text type="secondary">未配置</Typography.Text>
              )}
            </div>
            <div>
              <div className="field-label">拒绝的 Agent（denied_agents）</div>
              {system.deniedAgents.length ? (
                <Space wrap size={[4, 4]}>
                  {system.deniedAgents.map((agent) => (
                    <Tag color="red" key={agent}>
                      {agent}
                    </Tag>
                  ))}
                </Space>
              ) : (
                <Typography.Text type="secondary">无</Typography.Text>
              )}
            </div>
          </div>
        ) : (
          <Skeleton active paragraph={{ rows: 2 }} title={false} />
        )}

        {collectionsError ? (
          <Alert
            type="warning"
            showIcon
            className="settings-alert"
            message="集合点数加载失败"
            description={collectionsError}
            action={
              <Button size="small" onClick={() => void loadCollections()}>
                重试
              </Button>
            }
          />
        ) : null}

        <Table<CollectionInfo>
          rowKey={(record) => record.name}
          size="small"
          loading={systemLoading || collectionsLoading}
          columns={columns}
          dataSource={mergedCollections}
          pagination={false}
          locale={{
            emptyText: collectionsError ? '加载失败' : '没有集合',
          }}
        />
      </Card>

      <ConfirmAction
        open={modelAction !== null}
        onClose={() => setModelAction(null)}
        title={modelAction === 'load' ? '加载嵌入模型' : '卸载嵌入模型'}
        description={
          modelAction === 'load'
            ? '将立即请求 daemon 加载 BGE-M3。加载期间检索请求可能延迟。'
            : '将立即请求 daemon 卸载 BGE-M3 并释放显存，后续检索会等待重新加载。'
        }
        warning="该操作会影响所有 Agent 的检索性能，并写入管理审计日志。"
        okText={modelAction === 'load' ? '确认加载' : '确认卸载'}
        danger={modelAction === 'unload'}
        successMessage={modelAction === 'load' ? '模型加载请求已提交' : '模型卸载请求已提交'}
        onConfirm={async () => {
          if (modelAction === 'load') await api.loadModel();
          if (modelAction === 'unload') await api.unloadModel();
          await loadSystem();
        }}
      />
    </div>
  );
}
