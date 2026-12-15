import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useState,
  type ReactNode,
} from 'react';
import { ApiError, api, setCsrfToken, setUnauthorizedHandler } from './api';

interface AuthContextValue {
  ready: boolean;
  authenticated: boolean;
  sessionExpired: boolean;
  login: (password: string) => Promise<void>;
  /** Resolves true only when the server confirmed session revocation. */
  logout: () => Promise<boolean>;
}

const AuthContext = createContext<AuthContextValue | null>(null);

export function AuthProvider({ children }: { children: ReactNode }) {
  const [ready, setReady] = useState(false);
  const [authenticated, setAuthenticated] = useState(false);
  const [sessionExpired, setSessionExpired] = useState(false);

  useEffect(() => {
    let cancelled = false;
    api
      .me()
      .then((me) => {
        if (cancelled) return;
        if (me.authenticated) {
          setCsrfToken(me.csrf_token);
          setAuthenticated(true);
        } else {
          setCsrfToken(null);
          setAuthenticated(false);
        }
      })
      .catch(() => {
        if (cancelled) return;
        setCsrfToken(null);
        setAuthenticated(false);
      })
      .finally(() => {
        if (!cancelled) setReady(true);
      });
    return () => {
      cancelled = true;
    };
  }, []);

  useEffect(() => {
    setUnauthorizedHandler(() => {
      setCsrfToken(null);
      setAuthenticated(false);
      setSessionExpired(true);
    });
    return () => setUnauthorizedHandler(null);
  }, []);

  const login = useCallback(async (password: string) => {
    const response = await api.login(password);
    const loginToken = response.csrf_token ?? null;
    setCsrfToken(loginToken);

    // The contract requires a fresh `/me` after login; it is also the
    // authoritative source for the per-session CSRF token.
    const me = await api.me();
    if (!me.authenticated) {
      setCsrfToken(null);
      throw new ApiError('登录状态校验失败，请重试。', 401);
    }
    const token = me.csrf_token ?? loginToken;
    if (!token) {
      setCsrfToken(null);
      throw new ApiError('服务端未返回 CSRF 令牌，出于安全考虑已阻止登录。', 500);
    }
    setCsrfToken(token);
    setSessionExpired(false);
    setAuthenticated(true);
    setReady(true);
  }, []);

  const logout = useCallback(async () => {
    let serverRevoked = false;
    try {
      await api.logout();
      serverRevoked = true;
    } catch {
      // The local session is always cleared, even if the server call fails.
    } finally {
      setCsrfToken(null);
      setAuthenticated(false);
      setSessionExpired(false);
      setReady(true);
    }
    return serverRevoked;
  }, []);

  const value = useMemo<AuthContextValue>(
    () => ({ ready, authenticated, sessionExpired, login, logout }),
    [ready, authenticated, sessionExpired, login, logout],
  );

  return <AuthContext.Provider value={value}>{children}</AuthContext.Provider>;
}

export function useAuth(): AuthContextValue {
  const context = useContext(AuthContext);
  if (!context) throw new Error('useAuth 必须在 AuthProvider 内使用');
  return context;
}
