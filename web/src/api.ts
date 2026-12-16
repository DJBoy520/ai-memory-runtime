/**
 * HTTP client for the amr-admin sidecar.
 *
 * Security notes:
 * - The CSRF token lives in module memory only (never localStorage/sessionStorage).
 * - The session cookie is HttpOnly and sent with `credentials: "include"`.
 * - Every mutating request carries `X-CSRF-Token`.
 * - Passwords, CSRF tokens and private keys are never logged.
 */

import type {
  AccessUpdateResult,
  AdminSettings,
  AgentCreatePayload,
  AgentImportResult,
  AgentMutationResult,
  AgentsPayload,
  AgentUpdatePayload,
  AuditEntry,
  AuthLoginResponse,
  AuthMeResponse,
  CandidatePage,
  CertInfo,
  CollectionInfo,
  ConfigUpdateResult,
  DeadLetter,
  JsonRecord,
  MemoryDetail,
  MemoryRecord,
  MutationResult,
  OutboxSummary,
  Overview,
  Paged,
  ProjectSummary,
  ReplayResult,
  RuntimeConfig,
  SessionDetail,
  SessionSummary,
  SystemInfo,
  TlsUpdateResult,
} from './types';
import {
  normalizeAgentImportResult,
  normalizeAgentMutationResult,
  normalizeAgentsPayload,
  normalizeCandidates,
  normalizeCert,
  normalizeCollections,
  normalizeConfigUpdateResult,
  normalizeDeadLetter,
  normalizeMemoryDetail,
  normalizeOutboxSummary,
  normalizeOverview,
  normalizePaged,
  normalizeProjects,
  normalizeRuntimeConfig,
  normalizeSessionDetail,
  normalizeSession,
  normalizeSettings,
  normalizeSystem,
  normalizeAuditEntry,
  normalizeMemory,
} from './normalize';
import { isRecord } from './utils';

let csrfToken: string | null = null;
let unauthorizedHandler: (() => void) | null = null;

export function setCsrfToken(token: string | null | undefined): void {
  csrfToken = typeof token === 'string' && token.trim() ? token.trim() : null;
}

export function hasCsrfToken(): boolean {
  return Boolean(csrfToken);
}

/** Registers the global 401 handler (wired to the auth provider). */
export function setUnauthorizedHandler(handler: (() => void) | null): void {
  unauthorizedHandler = handler;
}

export class ApiError extends Error {
  readonly status: number;
  readonly payload?: unknown;

  constructor(message: string, status: number, payload?: unknown) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
    this.payload = payload;
  }
}

export function getErrorMessage(error: unknown): string {
  if (error instanceof ApiError) return error.message;
  if (error instanceof Error && error.message) return error.message;
  return '发生未知错误，请稍后重试。';
}

export function isVersionConflict(error: unknown): boolean {
  if (!(error instanceof ApiError)) return false;
  if (error.status === 409) return true;
  return /version[\s_-]*conflict|版本冲突/i.test(error.message);
}

export function isLockoutError(error: unknown): boolean {
  if (!(error instanceof ApiError)) return false;
  if (error.status !== 400 && error.status !== 409) return false;
  return /lockout|confirm_lockout|lock out|屏蔽|锁定|当前.*IP|would block/i.test(error.message);
}

export function getConflictCurrentVersion(error: unknown): number | undefined {
  if (!(error instanceof ApiError) || !isRecord(error.payload)) return undefined;
  const value = error.payload.current_version;
  return typeof value === 'number' && Number.isFinite(value) ? value : undefined;
}

function extractErrorMessage(payload: unknown, fallback: string): string {
  if (typeof payload === 'string' && payload.trim()) {
    // Never render a full proxy HTML page in the console; keep errors short.
    const cleaned = payload.replace(/<[^>]+>/g, ' ').replace(/\s+/g, ' ').trim();
    if (cleaned) return cleaned.length > 240 ? `${cleaned.slice(0, 240)}…` : cleaned;
  }
  if (!isRecord(payload)) return fallback;
  const detail = payload.detail;
  if (typeof detail === 'string' && detail.trim()) return detail.trim();
  if (Array.isArray(detail)) {
    const messages = detail
      .map((item) => {
        if (typeof item === 'string') return item;
        if (isRecord(item)) {
          const msg = typeof item.msg === 'string' ? item.msg : undefined;
          const loc = Array.isArray(item.loc)
            ? item.loc.filter((part) => typeof part === 'string' && part !== 'body').join('.')
            : '';
          if (msg) return loc ? `${loc}: ${msg}` : msg;
        }
        return undefined;
      })
      .filter((item): item is string => Boolean(item));
    if (messages.length) return messages.join('；');
  }
  if (isRecord(detail)) {
    const nestedMessage = detail.message ?? detail.detail;
    if (typeof nestedMessage === 'string' && nestedMessage.trim()) return nestedMessage.trim();
  }
  if (typeof payload.message === 'string' && payload.message.trim()) return payload.message.trim();
  if (typeof payload.error === 'string' && payload.error.trim()) return payload.error.trim();
  if (isRecord(payload.error)) {
    const errorMessage = payload.error.message;
    if (typeof errorMessage === 'string' && errorMessage.trim()) return errorMessage.trim();
  }
  return fallback;
}

interface RequestOptions {
  method?: 'GET' | 'POST' | 'PUT' | 'DELETE' | 'PATCH';
  body?: unknown;
  /** Login is the only mutation that does not yet have a CSRF token. */
  csrf?: boolean;
  handleUnauthorized?: boolean;
}

async function request<T>(path: string, options: RequestOptions = {}): Promise<T> {
  const method = options.method ?? 'GET';
  const mutation = method !== 'GET';
  const useCsrf = options.csrf !== false;

  if (mutation && useCsrf && !csrfToken) {
    throw new ApiError('缺少 CSRF 令牌，请重新登录后再试。', 403);
  }

  const headers: Record<string, string> = { Accept: 'application/json' };
  if (options.body !== undefined) headers['Content-Type'] = 'application/json';
  if (mutation && useCsrf && csrfToken) headers['X-CSRF-Token'] = csrfToken;

  let response: Response;
  try {
    response = await fetch(path, {
      method,
      credentials: 'include',
      headers,
      body: options.body === undefined ? undefined : JSON.stringify(options.body),
      cache: 'no-store',
    });
  } catch {
    throw new ApiError('无法连接管理服务，请确认 amr-admin 正在运行且网络可达。', 0);
  }

  const text = await response.text();
  let payload: unknown = null;
  if (text) {
    try {
      payload = JSON.parse(text) as unknown;
    } catch {
      payload = text;
    }
  }

  if (response.status === 401) {
    if (options.handleUnauthorized !== false) unauthorizedHandler?.();
    throw new ApiError(
      extractErrorMessage(payload, '登录状态已失效，请重新登录。'),
      401,
      payload,
    );
  }

  if (!response.ok) {
    throw new ApiError(
      extractErrorMessage(payload, `请求失败（HTTP ${response.status}）。`),
      response.status,
      payload,
    );
  }

  return payload as T;
}

type QueryValue = string | number | boolean | null | undefined;

function withQuery(path: string, params: Record<string, QueryValue>): string {
  const search = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value === undefined || value === null || value === '') continue;
    search.set(key, String(value));
  }
  const query = search.toString();
  return query ? `${path}?${query}` : path;
}

function pathId(id: string): string {
  return encodeURIComponent(id);
}

export interface MemoryListParams {
  q?: string;
  project_id?: string;
  type?: string;
  status?: string;
  limit?: number;
  offset?: number;
}

export interface SessionListParams {
  project_id?: string;
  agent?: string;
  limit?: number;
  offset?: number;
}

export interface AuditListParams {
  limit?: number;
  memory_id?: string;
}

export interface UpdateMemoryPayload {
  content: string;
  expected_version: number;
  change_reason: string;
}

export interface UpdateMemoryStatusPayload {
  status: string;
  superseded_by?: string;
}

export interface ApproveCandidatePayload {
  project_id: string;
  evidence_digest: string;
  expected_version?: number;
  change_reason?: string;
}

export interface TlsPayload {
  cert_pem: string;
  key_pem: string;
  client_ca_pem?: string;
  require_client_cert?: boolean;
}

export interface AccessPayload {
  allow_cidrs: string[];
  deny_cidrs: string[];
  trusted_proxies: string[];
  confirm_lockout?: boolean;
}

export const api = {
  // -- authentication --------------------------------------------------
  login(password: string): Promise<AuthLoginResponse> {
    return request<AuthLoginResponse>('/api/auth/login', {
      method: 'POST',
      body: { password },
      csrf: false,
      handleUnauthorized: false,
    });
  },

  logout(): Promise<{ ok?: boolean }> {
    return request<{ ok?: boolean }>('/api/auth/logout', {
      method: 'POST',
      handleUnauthorized: false,
    });
  },

  me(): Promise<AuthMeResponse> {
    return request<AuthMeResponse>('/api/auth/me', { handleUnauthorized: false });
  },

  health(): Promise<{ status?: string }> {
    return request<{ status?: string }>('/healthz', { handleUnauthorized: false });
  },

  // -- overview / projects --------------------------------------------
  async overview(): Promise<Overview> {
    return normalizeOverview(await request<unknown>('/api/overview'));
  },

  async projects(): Promise<ProjectSummary[]> {
    return normalizeProjects(await request<unknown>('/api/projects'));
  },

  // -- memories --------------------------------------------------------
  async memories(params: MemoryListParams = {}): Promise<Paged<MemoryRecord>> {
    const raw = await request<unknown>(
      withQuery('/api/memories', {
        q: params.q,
        project_id: params.project_id,
        type: params.type,
        status: params.status,
        limit: params.limit,
        offset: params.offset,
      }),
    );
    return normalizePaged(raw, normalizeMemory, {
      itemKey: 'items',
      fallbackLimit: params.limit ?? 20,
      fallbackOffset: params.offset ?? 0,
    });
  },

  async memory(memoryId: string): Promise<MemoryDetail> {
    return normalizeMemoryDetail(await request<unknown>(`/api/memories/${pathId(memoryId)}`));
  },

  updateMemory(memoryId: string, payload: UpdateMemoryPayload): Promise<MutationResult> {
    return request<MutationResult>(`/api/memories/${pathId(memoryId)}/update`, {
      method: 'POST',
      body: payload,
    });
  },

  updateMemoryStatus(
    memoryId: string,
    payload: UpdateMemoryStatusPayload,
  ): Promise<MutationResult> {
    return request<MutationResult>(`/api/memories/${pathId(memoryId)}/status`, {
      method: 'POST',
      body: payload,
    });
  },

  deleteMemory(memoryId: string, reason: string): Promise<MutationResult> {
    return request<MutationResult>(`/api/memories/${pathId(memoryId)}`, {
      method: 'DELETE',
      body: { reason },
    });
  },

  // -- candidates ------------------------------------------------------
  async candidates(projectId: string): Promise<CandidatePage> {
    return normalizeCandidates(
      await request<unknown>(withQuery('/api/candidates', { project_id: projectId })),
    );
  },

  approveCandidate(candidateId: string, payload: ApproveCandidatePayload): Promise<unknown> {
    return request<unknown>(`/api/candidates/${pathId(candidateId)}/approve`, {
      method: 'POST',
      body: payload,
    });
  },

  rejectCandidate(candidateId: string, payload: { project_id: string; reason: string }): Promise<unknown> {
    return request<unknown>(`/api/candidates/${pathId(candidateId)}/reject`, {
      method: 'POST',
      body: payload,
    });
  },

  // -- outbox ----------------------------------------------------------
  async outbox(): Promise<OutboxSummary> {
    return normalizeOutboxSummary(await request<unknown>('/api/outbox'));
  },

  async deadLetters(limit = 100): Promise<Paged<DeadLetter>> {
    const raw = await request<unknown>(withQuery('/api/outbox/dead-letters', { limit }));
    return normalizePaged(raw, normalizeDeadLetter, {
      itemKey: 'dead_letters',
      fallbackLimit: limit,
    });
  },

  replayOutbox(taskIds?: number[]): Promise<ReplayResult> {
    const body = taskIds && taskIds.length ? { task_ids: taskIds } : {};
    return request<ReplayResult>('/api/outbox/replay', { method: 'POST', body });
  },

  // -- sessions / audit -------------------------------------------------
  async sessions(params: SessionListParams = {}): Promise<Paged<SessionSummary>> {
    const raw = await request<unknown>(
      withQuery('/api/sessions', {
        project_id: params.project_id,
        agent: params.agent,
        limit: params.limit,
        offset: params.offset,
      }),
    );
    return normalizePaged(raw, normalizeSession, {
      itemKey: 'items',
      fallbackLimit: params.limit ?? 20,
      fallbackOffset: params.offset ?? 0,
    });
  },

  async session(sessionId: string): Promise<SessionDetail> {
    return normalizeSessionDetail(await request<unknown>(`/api/sessions/${pathId(sessionId)}`));
  },

  async audit(params: AuditListParams = {}): Promise<Paged<AuditEntry>> {
    const raw = await request<unknown>(
      withQuery('/api/audit', { limit: params.limit, memory_id: params.memory_id }),
    );
    return normalizePaged(raw, normalizeAuditEntry, {
      itemKey: 'items',
      fallbackLimit: params.limit ?? 50,
    });
  },

  // -- system ------------------------------------------------------------
  async system(): Promise<SystemInfo> {
    return normalizeSystem(await request<unknown>('/api/system'));
  },

  async collections(): Promise<CollectionInfo[]> {
    return normalizeCollections(await request<unknown>('/api/collections'));
  },

  loadModel(): Promise<unknown> {
    return request<unknown>('/api/system/model/load', { method: 'POST' });
  },

  unloadModel(): Promise<unknown> {
    return request<unknown>('/api/system/model/unload', { method: 'POST' });
  },

  snapshotCollection(collection: string): Promise<{ collection?: string; snapshot_name?: string }> {
    return request<{ collection?: string; snapshot_name?: string }>(
      `/api/collections/${pathId(collection)}/snapshot`,
      { method: 'POST', body: {} },
    );
  },

  // -- agent access (2.4.0) ---------------------------------------------
  async agents(): Promise<AgentsPayload> {
    return normalizeAgentsPayload(await request<unknown>('/api/agents'));
  },

  async createAgent(payload: AgentCreatePayload): Promise<AgentMutationResult> {
    return normalizeAgentMutationResult(
      await request<unknown>('/api/agents', { method: 'POST', body: payload }),
    );
  },

  async updateAgent(
    agentId: string,
    payload: AgentUpdatePayload,
  ): Promise<AgentMutationResult> {
    return normalizeAgentMutationResult(
      await request<unknown>(`/api/agents/${pathId(agentId)}`, {
        method: 'PATCH',
        body: payload,
      }),
    );
  },

  async rotateAgentToken(agentId: string): Promise<AgentMutationResult> {
    return normalizeAgentMutationResult(
      await request<unknown>(`/api/agents/${pathId(agentId)}/rotate`, {
        method: 'POST',
        body: {},
      }),
    );
  },

  async deleteAgent(agentId: string, reason?: string): Promise<AgentMutationResult> {
    return normalizeAgentMutationResult(
      await request<unknown>(
        withQuery(`/api/agents/${pathId(agentId)}`, { reason }),
        { method: 'DELETE' },
      ),
    );
  },

  exportAgents(): Promise<JsonRecord> {
    return request<JsonRecord>('/api/agents/export');
  },

  async importAgents(payload: JsonRecord): Promise<AgentImportResult> {
    return normalizeAgentImportResult(
      await request<unknown>('/api/agents/import', { method: 'POST', body: payload }),
    );
  },

  // -- structured runtime config (2.4.0) --------------------------------
  async config(): Promise<RuntimeConfig> {
    return normalizeRuntimeConfig(await request<unknown>('/api/config'));
  },

  async updateConfig(updates: Record<string, unknown>, expectedVersion?: number): Promise<ConfigUpdateResult> {
    return normalizeConfigUpdateResult(
      await request<unknown>('/api/config', { method: 'PATCH', body: { updates, expected_version: expectedVersion } }),
    );
  },

  // -- settings ----------------------------------------------------------
  async settings(): Promise<AdminSettings> {
    return normalizeSettings(await request<unknown>('/api/settings'));
  },

  async cert(): Promise<CertInfo> {
    return normalizeCert(await request<unknown>('/api/settings/cert'));
  },

  updateAccess(payload: AccessPayload): Promise<AccessUpdateResult> {
    return request<AccessUpdateResult>('/api/settings/access', {
      method: 'PUT',
      body: payload,
    });
  },

  updateTls(payload: TlsPayload): Promise<TlsUpdateResult> {
    return request<TlsUpdateResult>('/api/settings/tls', { method: 'POST', body: payload });
  },

  changePassword(payload: { current_password: string; new_password: string }): Promise<{ ok?: boolean }> {
    return request<{ ok?: boolean }>('/api/settings/password', { method: 'POST', body: payload });
  },
};
