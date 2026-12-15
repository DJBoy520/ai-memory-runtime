import { App as AntdApp, Button, ConfigProvider, Result } from 'antd';
import zhCN from 'antd/locale/zh_CN';
import { lazy, Suspense, type ReactNode } from 'react';
import {
  BrowserRouter,
  Navigate,
  Route,
  Routes,
  useLocation,
  useNavigate,
} from 'react-router-dom';
import LoadingScreen from './components/LoadingScreen';
import AppLayout from './components/AppLayout';
import { AuthProvider, useAuth } from './auth';

const Login = lazy(() => import('./pages/Login'));
const Dashboard = lazy(() => import('./pages/Dashboard'));
const Memories = lazy(() => import('./pages/Memories'));
const Candidates = lazy(() => import('./pages/Candidates'));
const Outbox = lazy(() => import('./pages/Outbox'));
const Sessions = lazy(() => import('./pages/Sessions'));
const Audit = lazy(() => import('./pages/Audit'));
const Settings = lazy(() => import('./pages/Settings'));

function ProtectedRoute({ children }: { children: ReactNode }) {
  const { ready, authenticated, sessionExpired } = useAuth();
  const location = useLocation();

  if (!ready) return <LoadingScreen label="正在验证管理会话…" />;
  if (!authenticated) {
    return (
      <Navigate
        to="/login"
        replace
        state={{
          from: `${location.pathname}${location.search}`,
          expired: sessionExpired,
        }}
      />
    );
  }
  return <>{children}</>;
}

function NotFound() {
  const navigate = useNavigate();
  return (
    <div className="page">
      <Result
        status="404"
        title="页面不存在"
        subTitle="该管理页面不存在或已被移除。"
        extra={
          <Button type="primary" onClick={() => navigate('/')}>
            返回总览
          </Button>
        }
      />
    </div>
  );
}

export default function App() {
  return (
    <ConfigProvider
      locale={zhCN}
      button={{ autoInsertSpace: false }}
      theme={{
        token: {
          colorPrimary: '#2563eb',
          colorLink: '#2563eb',
          colorBgLayout: '#f4f6fa',
          borderRadius: 8,
          fontFamily:
            '-apple-system, BlinkMacSystemFont, "Segoe UI", "PingFang SC", "Hiragino Sans GB", "Microsoft YaHei", Arial, sans-serif',
        },
        components: {
          Layout: {
            headerBg: '#ffffff',
            siderBg: '#ffffff',
            bodyBg: '#f4f6fa',
            footerBg: 'transparent',
          },
          Menu: {
            itemBorderRadius: 9,
            itemHeight: 42,
            itemSelectedBg: '#eff6ff',
            itemSelectedColor: '#1d4ed8',
          },
          Table: {
            headerBg: '#f8fafc',
          },
        },
      }}
    >
      <AntdApp>
        <AuthProvider>
          <BrowserRouter>
            <Suspense fallback={<LoadingScreen label="正在加载管理页面…" />}>
              <Routes>
                <Route path="/login" element={<Login />} />
                <Route
                  path="/"
                  element={
                    <ProtectedRoute>
                      <AppLayout />
                    </ProtectedRoute>
                  }
                >
                  <Route index element={<Dashboard />} />
                  <Route path="memories" element={<Memories />} />
                  <Route path="candidates" element={<Candidates />} />
                  <Route path="outbox" element={<Outbox />} />
                  <Route path="sessions" element={<Sessions />} />
                  <Route path="audit" element={<Audit />} />
                  <Route path="settings" element={<Settings />} />
                  <Route path="*" element={<NotFound />} />
                </Route>
              </Routes>
            </Suspense>
          </BrowserRouter>
        </AuthProvider>
      </AntdApp>
    </ConfigProvider>
  );
}
