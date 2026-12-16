import {
  AuditOutlined,
  DashboardOutlined,
  DatabaseOutlined,
  FileSearchOutlined,
  LogoutOutlined,
  MenuFoldOutlined,
  MenuUnfoldOutlined,
  RobotOutlined,
  SafetyCertificateOutlined,
  SettingOutlined,
  SyncOutlined,
  TeamOutlined,
} from '@ant-design/icons';
import {
  App,
  Breadcrumb,
  Button,
  Card,
  Drawer,
  Grid,
  Layout,
  Menu,
  Skeleton,
  Space,
  Tag,
} from 'antd';
import { Suspense, useEffect, useState, type ReactNode } from 'react';
import { Outlet, useLocation, useNavigate } from 'react-router-dom';
import { useAuth } from '../auth';

const { Header, Sider, Content, Footer } = Layout;

interface NavItem {
  key: string;
  path: string;
  label: string;
  icon: ReactNode;
}

const NAV_ITEMS: NavItem[] = [
  { key: '/', path: '/', label: '总览', icon: <DashboardOutlined /> },
  { key: '/memories', path: '/memories', label: '记忆', icon: <DatabaseOutlined /> },
  { key: '/candidates', path: '/candidates', label: '候选审核', icon: <FileSearchOutlined /> },
  { key: '/outbox', path: '/outbox', label: '记忆同步', icon: <SyncOutlined /> },
  { key: '/agents', path: '/agents', label: 'Agent 访问', icon: <RobotOutlined /> },
  { key: '/sessions', path: '/sessions', label: '会话', icon: <TeamOutlined /> },
  { key: '/audit', path: '/audit', label: '审计', icon: <AuditOutlined /> },
  { key: '/settings', path: '/settings', label: '设置', icon: <SettingOutlined /> },
];

function findNavItem(pathname: string): NavItem {
  if (pathname === '/') return NAV_ITEMS[0];
  return (
    NAV_ITEMS.find((item) => item.path !== '/' && pathname.startsWith(item.path)) ??
    NAV_ITEMS[0]
  );
}

interface NavigationProps {
  collapsed: boolean;
  selectedKey: string;
  onNavigate: (path: string) => void;
}

function Navigation({ collapsed, selectedKey, onNavigate }: NavigationProps) {
  return (
    <div className="nav-inner">
      <div className={`brand ${collapsed ? 'brand-collapsed' : ''}`}>
        <div className="brand-mark" aria-hidden>
          <DatabaseOutlined />
        </div>
        {!collapsed ? (
          <div className="brand-text">
            <div className="brand-name">AMR</div>
            <div className="brand-sub">管理控制台</div>
          </div>
        ) : null}
      </div>
      <Menu
        className="app-menu"
        mode="inline"
        theme="dark"
        selectedKeys={[selectedKey]}
        items={NAV_ITEMS.map((item) => ({
          key: item.key,
          icon: item.icon,
          label: item.label,
        }))}
        onClick={({ key }) => {
          const target = NAV_ITEMS.find((item) => item.key === key);
          if (target) onNavigate(target.path);
        }}
      />
      {!collapsed ? (
        <div className="nav-footnote">
          <SafetyCertificateOutlined />
          <span>Agent 准入 · 记忆同步 · 审计追溯</span>
        </div>
      ) : null}
    </div>
  );
}

export default function AppLayout() {
  const screens = Grid.useBreakpoint();
  const isMobile = screens.lg === false;
  const [collapsed, setCollapsed] = useState(false);
  const [mobileOpen, setMobileOpen] = useState(false);
  const navigate = useNavigate();
  const location = useLocation();
  const { modal, message } = App.useApp();
  const { logout } = useAuth();

  const selected = findNavItem(location.pathname);
  const selectedKey = selected.path;

  useEffect(() => {
    setMobileOpen(false);
  }, [location.pathname]);

  const handleNavigate = (path: string) => {
    if (location.pathname !== path) navigate(path);
    setMobileOpen(false);
  };

  const confirmLogout = () => {
    modal.confirm({
      title: '退出管理控制台？',
      content: '当前会话将被清除，需要重新输入管理密码才能继续操作。',
      okText: '退出登录',
      okButtonProps: { danger: true },
      cancelText: '取消',
      onOk: async () => {
        const serverRevoked = await logout();
        if (serverRevoked) {
          void message.success('已退出登录');
        } else {
          void message.warning('本地会话已清除，但服务端注销未确认；如使用共享终端，请关闭浏览器。');
        }
        navigate('/login', { replace: true });
      },
    });
  };

  return (
    <Layout className="app-shell">
      {!isMobile ? (
        <Sider
          className="app-sider"
          theme="dark"
          width={240}
          collapsedWidth={76}
          collapsed={collapsed}
          trigger={null}
        >
          <Navigation
            collapsed={collapsed}
            selectedKey={selectedKey}
            onNavigate={handleNavigate}
          />
        </Sider>
      ) : (
        <Drawer
          className="mobile-nav"
          placement="left"
          width={252}
          open={mobileOpen}
          onClose={() => setMobileOpen(false)}
          styles={{ body: { padding: 0 } }}
          title={null}
          closable={false}
        >
          <Navigation collapsed={false} selectedKey={selectedKey} onNavigate={handleNavigate} />
        </Drawer>
      )}

      <Layout className="app-main">
        <Header className="app-header">
          <div className="header-left">
            <Button
              type="text"
              className="nav-toggle"
              aria-label={isMobile ? '打开导航' : collapsed ? '展开导航' : '收起导航'}
              icon={
                isMobile ? <MenuUnfoldOutlined /> : collapsed ? <MenuUnfoldOutlined /> : <MenuFoldOutlined />
              }
              onClick={() => {
                if (isMobile) setMobileOpen(true);
                else setCollapsed((value) => !value);
              }}
            />
            <Breadcrumb
              className="header-breadcrumb"
              items={[{ title: 'AMR' }, { title: selected.label }]}
            />
          </div>
          <div className="header-right">
            <Tag className="header-tag">管理员</Tag>
            <Button
              type="text"
              icon={<LogoutOutlined />}
              onClick={confirmLogout}
              className="logout-button"
              aria-label="退出登录"
            />
          </div>
        </Header>

        <Content className="app-content">
          <Suspense
            fallback={
              <div className="page">
                <Card className="panel-card">
                  <Skeleton active paragraph={{ rows: 8 }} />
                </Card>
              </div>
            }
          >
            <Outlet />
          </Suspense>
        </Content>

        <Footer className="app-footer">
          <Space split={<span className="footer-dot">·</span>}>
            <span>AMR 管理控制台</span>
            <span>所有管理操作均写入审计日志</span>
          </Space>
        </Footer>
      </Layout>
    </Layout>
  );
}
