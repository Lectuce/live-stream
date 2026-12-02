'use client';

import { createContext, useCallback, useContext, useEffect, useMemo, useState } from 'react';
import { api, ApiError } from '@/lib/api';
import { defaultApiBase } from '@/lib/runtime-config';
import type { User } from '@/lib/types';

interface AuthContextValue {
  user: User | null;
  loading: boolean;
  apiBase: string;
  refresh: () => Promise<void>;
  updateUser: (next: User) => void;
  login: (email: string, password: string) => Promise<void>;
  register: (username: string, email: string, password: string) => Promise<void>;
  logout: () => Promise<void>;
}

const AuthContext = createContext<AuthContextValue | null>(null);

function userCacheKey(apiBase: string): string {
  return `live-stream-auth-user:${apiBase}`;
}

function readCachedUser(apiBase: string): User | null {
  if (typeof window === 'undefined') return null;
  try {
    const raw = window.localStorage.getItem(userCacheKey(apiBase));
    if (!raw) return null;
    const parsed = JSON.parse(raw) as User | null;
    return parsed && typeof parsed.user_id === 'number' && parsed.user_id > 0 ? parsed : null;
  } catch {
    return null;
  }
}

function writeCachedUser(apiBase: string, user: User | null): void {
  if (typeof window === 'undefined') return;
  try {
    if (user) {
      window.localStorage.setItem(userCacheKey(apiBase), JSON.stringify(user));
    } else {
      window.localStorage.removeItem(userCacheKey(apiBase));
    }
  } catch {
    // ignore storage quota errors
  }
}

export function AuthProvider({ children }: { children: React.ReactNode }) {
  const [user, setUser] = useState<User | null>(null);
  const [loading, setLoading] = useState(true);
  const [apiBase, setApiBase] = useState(() => defaultApiBase());

  const refresh = useCallback(async () => {
    const cached = readCachedUser(apiBase);
    if (cached) {
      setUser(cached);
      setLoading(false);
    } else {
      setLoading(true);
    }
    try {
      const result = await api.me(apiBase);
      setUser(result.data);
      writeCachedUser(apiBase, result.data);
    } catch (error) {
      if (error instanceof ApiError && error.status !== 401 && error.status !== 0) console.warn(error.message);
      if (error instanceof ApiError && error.status === 401) {
        setUser(null);
        writeCachedUser(apiBase, null);
      } else if (!cached) {
        setUser(null);
      }
    } finally {
      setLoading(false);
    }
  }, [apiBase]);

  useEffect(() => {
    const listener = (event: Event) => setApiBase((event as CustomEvent<string>).detail);
    window.addEventListener('live-stream-api-change', listener);
    return () => window.removeEventListener('live-stream-api-change', listener);
  }, []);

  useEffect(() => { queueMicrotask(() => void refresh()); }, [refresh]);

  const value = useMemo<AuthContextValue>(() => ({
    user,
    loading,
    apiBase,
    refresh,
    updateUser: (next) => {
      setUser(next);
      writeCachedUser(apiBase, next);
    },
    login: async (email, password) => {
      const result = await api.login(apiBase, email, password);
      setUser(result.data);
      writeCachedUser(apiBase, result.data);
    },
    register: async (username, email, password) => {
      await api.register(apiBase, username, email, password);
      const result = await api.login(apiBase, email, password);
      setUser(result.data);
      writeCachedUser(apiBase, result.data);
    },
    logout: async () => {
      await api.logout(apiBase);
      setUser(null);
      writeCachedUser(apiBase, null);
    },
  }), [apiBase, loading, refresh, user]);

  return <AuthContext.Provider value={value}>{children}</AuthContext.Provider>;
}

export function useAuth() {
  const context = useContext(AuthContext);
  if (!context) throw new Error('useAuth must be used inside AuthProvider');
  return context;
}
