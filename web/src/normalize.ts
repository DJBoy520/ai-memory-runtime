/**
 * Response normalizers.
 *
 * The admin HTTP API returns daemon RPC results unchanged (snake_case, no
 * `{data}` wrapper). Everything the UI consumes is converted here so pages do
 * not depend on transport details. Missing values stay `undefined`; nothing is
 * invented when the API omits a field.
 */

import type {
  AccessSettings,
  AdminSettings,
  AgentMutationResult,
  AgentRecord,
  AgentsPayload,
  AgentTemplate,
  AuditEntry,
  Candidate,
  CandidatePage,
  CertInfo,
  CollectionInfo,
  ConfigApplyMode,
  ConfigField,
  ConfigFieldType,
  ConfigUpdateResult,
  DeadLetter,
  EvidenceMessage,
  HealthInfo,
  JsonRecord,
  MemoryDetail,
  MemoryRecord,
  MemoryRevision,
  ModelInfo,
  OutboxSummary,
  Overview,
  Paged,
  ProjectSummary,
  RuntimeConfig,
  SessionCheckpoint,
  SessionDetail,
  SessionMessage,
  SessionSummary,
  SystemInfo,
  TlsSettings,
} from './types';
import {
  asNumber,
  asString,
  firstDefined,
  formatDate,
  getDaysRemaining,
  isRecord,
  parseJsonValue,
  pickBoolean,
  pickNumber,
  pickString,
  pickValue,
  toEpochMs,
  toStringList,
  uniqueTrimmed,
} from './utils';

function recordOf(value: unknown): JsonRecord {
  return isRecord(value) ? value : {};
}

function countMap(value: unknown): Record<string, number> {
  const source = recordOf(value);
  const result: Record<string, number> = {};
  for (const [key, raw] of Object.entries(source)) {
    const numeric = asNumber(raw);
    if (numeric !== undefined) result[key] = numeric;
  }
  return result;
}

function normalizeHealth(value: unknown): HealthInfo | undefined {
  if (!isRecord(value)) return undefined;
  const ok = pickBoolean(value, 'ok', 'healthy');
  const error = pickString(value, 'error');
  return {
    ok: ok ?? (error ? false : undefined),
    path: pickString(value, 'path', 'sqlite_path'),
    url: pickString(value, 'url'),
    sizeBytes: pickNumber(value, 'size_bytes', 'size'),
    error: error ?? null,
  };
}

function normalizeModel(value: unknown): ModelInfo | undefined {
  if (typeof value === 'string') return { state: value };
  if (!isRecord(value)) return undefined;
  return {
    state: pickString(value, 'state', 'status'),
    ok: pickBoolean(value, 'ok', 'healthy'),
    name: pickString(value, 'name', 'model', 'name_or_path'),
    device: pickString(value, 'device'),
    error: pickString(value, 'error') ?? null,
  };
}

export function normalizeOutboxSummary(value: unknown): OutboxSummary {
  const root = recordOf(value);
  const byStatus = countMap(
    firstDefined(
      value !== null && isRecord(root.by_status) ? root.by_status : undefined,
      isRecord(root.status_counts) ? root.status_counts : undefined,
    ),
  );
  const pending = firstDefined(asNumber(root.pending), byStatus.pending);
  const done = firstDefined(asNumber(root.done), byStatus.done);
  const deadLetter = firstDefined(
    asNumber(root.dead_letter),
    byStatus.dead_letter,
    asNumber(root.dead),
  );
  return {
    total: firstDefined(asNumber(root.total), pending !== undefined && done !== undefined && deadLetter !== undefined
      ? pending + done + deadLetter
      : undefined),
    counts: byStatus,
    pending,
    done,
    deadLetter,
    oldestPendingAt: asNumber(root.oldest_pending_at),
    oldestPendingAgeSeconds: asNumber(root.oldest_pending_age_seconds),
  };
}

export function normalizeOverview(raw: unknown): Overview {
  const root = recordOf(raw);
  const backup = recordOf(root.backup);
  const memoryCounts = recordOf(root.memory_counts);
  const candidateCounts = recordOf(root.candidate_counts);
  const outboxCounts = firstDefined(root.outbox_counts, root.outbox);
  const memoryByStatus = countMap(memoryCounts.by_status);
  const memoryByProject = countMap(memoryCounts.by_project);
  const totalFromStatuses = Object.values(memoryByStatus).reduce((sum, value) => sum + value, 0);
  return {
    version: pickString(root, 'version'),
    backup: isRecord(root.backup) ? {
      state: pickString(backup, 'state') ?? 'invalid',
      lastSuccess: asNumber(backup.last_success),
      memories: asNumber(backup.memories),
      collections: asNumber(backup.collections),
    } : undefined,
    generatedAt: asNumber(root.generated_at),
    uptimeSeconds: firstDefined(
      asNumber(root.uptime_seconds),
      asNumber(root.uptime),
      asNumber(root.process_uptime_seconds),
    ),
    degraded: toStringList(root.degraded),
    sqlite: normalizeHealth(root.sqlite),
    qdrant: normalizeHealth(root.qdrant),
    model: normalizeModel(root.model),
    memoryTotal: firstDefined(
      asNumber(memoryCounts.total),
      Object.keys(memoryByStatus).length ? totalFromStatuses : undefined,
    ),
    memoryByStatus,
    memoryByProject,
    candidatesPending: pickNumber(candidateCounts, 'pending'),
    outbox: normalizeOutboxSummary(outboxCounts),
    sessionCount: asNumber(root.session_count),
    messageCount: asNumber(root.message_count),
    dbSizeBytes: asNumber(root.db_size_bytes),
    raw: root,
  };
}

export function normalizeProjects(raw: unknown): ProjectSummary[] {
  const root = recordOf(raw);
  const list = Array.isArray(root.projects) ? root.projects : Array.isArray(raw) ? raw : [];
  return list
    .map((item): ProjectSummary | null => {
      if (typeof item === 'string') return { projectId: item };
      if (!isRecord(item)) return null;
      const projectId = pickString(item, 'project_id', 'project', 'id', 'name');
      if (!projectId) return null;
      return {
        projectId,
        memoryCount: pickNumber(item, 'memory_count', 'memories'),
        sessionCount: pickNumber(item, 'session_count', 'sessions'),
      };
    })
    .filter((item): item is ProjectSummary => item !== null);
}

function normalizeStringArrayField(root: JsonRecord, key: string): string[] {
  return toStringList(root[key]);
}

export function normalizeMemory(raw: unknown): MemoryRecord {
  if (!isRecord(raw)) throw new Error('记忆记录格式无法识别');
  return {
    memory_id: pickString(raw, 'memory_id', 'id') ?? '',
    project_id: pickString(raw, 'project_id'),
    type: pickString(raw, 'type'),
    status: pickString(raw, 'status'),
    version: asNumber(raw.version),
    content: pickString(raw, 'content'),
    content_snippet: pickString(raw, 'content_snippet'),
    content_length: asNumber(raw.content_length),
    content_truncated: pickBoolean(raw, 'content_truncated'),
    source_agent: pickString(raw, 'source_agent'),
    collection_name: pickString(raw, 'collection_name'),
    projection_class: pickString(raw, 'projection_class'),
    projection_revision: asNumber(raw.projection_revision),
    created_at: asNumber(raw.created_at),
    updated_at: asNumber(raw.updated_at),
    valid_from: asNumber(raw.valid_from),
    valid_to: raw.valid_to === null ? null : asNumber(raw.valid_to),
    validity_type: pickString(raw, 'validity_type'),
    confidence: asNumber(raw.confidence),
    importance: asNumber(raw.importance),
    mention_count: asNumber(raw.mention_count),
    subject: pickString(raw, 'subject'),
    predicate: pickString(raw, 'predicate'),
    object: raw.object === null ? null : pickString(raw, 'object'),
    superseded_by: raw.superseded_by === null ? null : pickString(raw, 'superseded_by'),
    superseded_at: raw.superseded_at === null ? null : asNumber(raw.superseded_at),
    previous_version_id: raw.previous_version_id === null ? null : pickString(raw, 'previous_version_id'),
    root_memory_id: raw.root_memory_id === null ? null : pickString(raw, 'root_memory_id'),
    protection_level: pickString(raw, 'protection_level'),
    scope: pickString(raw, 'scope'),
    conflict_policy: pickString(raw, 'conflict_policy'),
    created_by_agent: pickString(raw, 'created_by_agent'),
    updated_by_agent: pickString(raw, 'updated_by_agent'),
    source_refs: normalizeStringArrayField(raw, 'source_refs'),
    conflicts_with: normalizeStringArrayField(raw, 'conflicts_with'),
    content_hash: pickString(raw, 'content_hash'),
    qdrant_point_id: pickString(raw, 'qdrant_point_id'),
    curation_batch_id: raw.curation_batch_id === null ? null : pickString(raw, 'curation_batch_id'),
    last_reconciled_at: raw.last_reconciled_at === null ? null : asNumber(raw.last_reconciled_at),
    deleted_at: raw.deleted_at === null ? null : asNumber(raw.deleted_at),
    deleted_by: raw.deleted_by === null ? null : pickString(raw, 'deleted_by'),
    deletion_reason: raw.deletion_reason === null ? null : pickString(raw, 'deletion_reason'),
    raw,
  };
}

export function normalizeRevision(raw: unknown): MemoryRevision {
  const root = recordOf(raw);
  return {
    id: asNumber(root.id),
    memory_id: pickString(root, 'memory_id'),
    version: asNumber(root.version),
    content: pickString(root, 'content'),
    updated_by_agent: pickString(root, 'updated_by_agent'),
    updated_at: asNumber(root.updated_at),
    change_reason: root.change_reason === null ? null : pickString(root, 'change_reason'),
    raw: root,
  };
}

export function normalizeEvidence(raw: unknown): EvidenceMessage {
  const root = recordOf(raw);
  return {
    message_id: pickString(root, 'message_id'),
    session_id: pickString(root, 'session_id'),
    evidence_strength: asNumber(root.evidence_strength),
    linked_at: asNumber(root.linked_at),
    role: pickString(root, 'role'),
    content: pickString(root, 'content', 'excerpt', 'snippet'),
    content_truncated: pickBoolean(root, 'content_truncated'),
    original_characters: asNumber(root.original_characters),
    sequence: asNumber(root.sequence),
    source_type: pickString(root, 'source_type'),
    created_at: asNumber(root.created_at),
    raw: root,
  };
}

export function normalizeAuditEntry(raw: unknown): AuditEntry {
  const root = recordOf(raw);
  return {
    source: pickString(root, 'source', 'kind', 'log_type'),
    id: asNumber(root.id) ?? pickString(root, 'id'),
    memory_id: root.memory_id === null ? null : pickString(root, 'memory_id'),
    target: root.target === null ? null : pickString(root, 'target'),
    actor: pickString(root, 'actor', 'operator'),
    action: pickString(root, 'action'),
    detail: parseJsonValue(pickValue(root, 'detail', 'details')),
    created_at: firstDefined<number | string>(
      asNumber(root.created_at),
      pickString(root, 'created_at'),
    ),
    raw: root,
  };
}

export function normalizeMemoryDetail(raw: unknown): MemoryDetail {
  const root = recordOf(raw);
  if (!isRecord(root.memory)) throw new Error('记忆详情响应缺少 memory 字段');
  return {
    memory: normalizeMemory(root.memory),
    revisions: Array.isArray(root.revisions) ? root.revisions.map(normalizeRevision) : [],
    evidence: Array.isArray(root.evidence) ? root.evidence.map(normalizeEvidence) : [],
    audit: Array.isArray(root.audit) ? root.audit.map(normalizeAuditEntry) : [],
  };
}

interface PagedOptions {
  itemKey: string;
  fallbackLimit?: number;
  fallbackOffset?: number;
}

export function normalizePaged<T>(
  raw: unknown,
  mapItem: (item: unknown) => T,
  options: PagedOptions,
): Paged<T> {
  const root = isRecord(raw) ? raw : {};
  const candidateLists = [root[options.itemKey], root.items, root.data, root.results];
  const list = candidateLists.find((value): value is unknown[] => Array.isArray(value));
  if (!list) {
    if (Array.isArray(raw)) {
      const items = raw.map(mapItem);
      return {
        items,
        total: items.length,
        totalKnown: false,
        limit: options.fallbackLimit ?? items.length,
        offset: options.fallbackOffset ?? 0,
      };
    }
    const total = asNumber(root.total);
    if (total === 0 && isRecord(raw)) {
      return {
        items: [],
        total: 0,
        totalKnown: true,
        limit: options.fallbackLimit ?? 20,
        offset: options.fallbackOffset ?? 0,
      };
    }
    throw new Error(`接口返回的列表格式无法识别（缺少 ${options.itemKey}）`);
  }
  const items = list.map((item) => {
    if (!isRecord(item)) throw new Error('接口返回了无法识别的列表项');
    return mapItem(item);
  });
  const total = asNumber(root.total);
  const limit = firstDefined(asNumber(root.limit), options.fallbackLimit, items.length) ?? items.length;
  const offset = firstDefined(asNumber(root.offset), options.fallbackOffset, 0) ?? 0;
  return {
    items,
    total: total ?? items.length,
    totalKnown: total !== undefined,
    limit,
    offset,
  };
}

export function normalizeCandidate(raw: unknown): Candidate {
  const root = recordOf(raw);
  const snapshot = recordOf(parseJsonValue(root.evidence_snapshot));
  const spansRaw = parseJsonValue(root.extracted_spans);
  const spans = Array.isArray(spansRaw) ? spansRaw : [];
  const evidenceRaw = firstDefined(
    Array.isArray(root.evidence_messages) ? root.evidence_messages : undefined,
    Array.isArray(snapshot.messages) ? snapshot.messages : undefined,
  );
  return {
    candidate_id: pickString(root, 'candidate_id', 'id') ?? '',
    project_id: pickString(root, 'project_id'),
    session_id: pickString(root, 'session_id', 'batch_id'),
    operation: pickString(root, 'operation'),
    target_memory: isRecord(root.target_memory) ? normalizeMemory(root.target_memory) : null,
    content: pickString(root, 'content'),
    evidence_source_ids: normalizeStringArrayField(root, 'evidence_source_ids'),
    evidence_messages: Array.isArray(evidenceRaw)
      ? evidenceRaw.filter(isRecord).map(normalizeEvidence)
      : [],
    evidence_digest: pickString(root, 'evidence_digest', 'evidence_snapshot.digest'),
    extracted_spans: spans,
    state: pickString(root, 'state'),
    llm_confidence: asNumber(root.llm_confidence),
    confidence: asNumber(root.confidence),
    created_at: asNumber(root.created_at),
    rationale: root.rationale === null ? null : pickString(root, 'rationale'),
    model_name: root.model_name === null ? null : pickString(root, 'model_name'),
    prompt_version: root.prompt_version === null ? null : pickString(root, 'prompt_version'),
    omitted_evidence_messages: asNumber(root.omitted_evidence_messages),
    raw: root,
  };
}

export function normalizeCandidates(raw: unknown): CandidatePage {
  const root = recordOf(raw);
  const page = normalizePaged(raw, normalizeCandidate, { itemKey: 'candidates', fallbackLimit: 20 });
  return {
    ...page,
    resultsTruncated: Boolean(root.results_truncated),
  };
}

export function normalizeDeadLetter(raw: unknown): DeadLetter {
  const root = recordOf(raw);
  const id = asNumber(root.id);
  if (id === undefined) throw new Error('同步失败记录缺少任务 ID');
  return {
    id,
    target_collection: pickString(root, 'target_collection', 'collections'),
    memory_id: pickString(root, 'memory_id'),
    projection_revision: asNumber(root.projection_revision),
    retry_count: asNumber(root.retry_count),
    last_error: pickString(root, 'last_error') ?? null,
    dead_letter_at: asNumber(root.dead_letter_at),
    raw: root,
  };
}

export function normalizeSession(raw: unknown): SessionSummary {
  const root = recordOf(raw);
  return {
    session_id: pickString(root, 'session_id', 'id') ?? '',
    agent_id: pickString(root, 'agent_id', 'agent'),
    project_id: pickString(root, 'project_id'),
    started_at: asNumber(root.started_at),
    ended_at: root.ended_at === null ? null : asNumber(root.ended_at),
    message_count: asNumber(root.message_count),
    status: pickString(root, 'status'),
    raw: root,
  };
}

function normalizeSessionMessage(raw: unknown): SessionMessage {
  const root = recordOf(raw);
  return {
    message_id: pickString(root, 'message_id', 'id') ?? '',
    role: pickString(root, 'role'),
    content: pickString(root, 'content'),
    content_hash: pickString(root, 'content_hash'),
    sequence: asNumber(root.sequence),
    timestamp: asNumber(root.timestamp) ?? asNumber(root.created_at),
    raw: root,
  };
}

function normalizeCheckpoint(raw: unknown): SessionCheckpoint {
  const root = recordOf(raw);
  return {
    checkpoint_id: pickString(root, 'checkpoint_id'),
    session_id: pickString(root, 'session_id'),
    agent_id: pickString(root, 'agent_id'),
    project_id: pickString(root, 'project_id'),
    completed: toStringList(root.completed),
    in_progress: toStringList(root.in_progress),
    next_steps: toStringList(root.next_steps),
    context: parseJsonValue(root.context),
    created_at: asNumber(root.created_at),
    updated_at: asNumber(root.updated_at),
    raw: root,
  };
}

export function normalizeSessionDetail(raw: unknown): SessionDetail {
  const root = recordOf(raw);
  if (!isRecord(root.session)) throw new Error('会话详情响应缺少 session 字段');
  const messages = Array.isArray(root.messages)
    ? root.messages.filter(isRecord).map(normalizeSessionMessage)
    : [];
  const checkpointsRaw = firstDefined(
    Array.isArray(root.checkpoints) ? root.checkpoints : undefined,
    isRecord(root.checkpoint) ? [root.checkpoint] : undefined,
  );
  return {
    session: normalizeSession(root.session),
    messages,
    messageCount: asNumber(root.message_count) ?? messages.length,
    messagesTruncated: Boolean(root.messages_truncated),
    checkpoints: Array.isArray(checkpointsRaw)
      ? checkpointsRaw.filter(isRecord).map(normalizeCheckpoint)
      : [],
  };
}

export function normalizeCollections(raw: unknown): CollectionInfo[] {
  if (Array.isArray(raw)) {
    return raw
      .map((item): CollectionInfo | null => {
        if (typeof item === 'string') return { name: item };
        if (!isRecord(item)) return null;
        const name = pickString(item, 'name', 'collection');
        if (!name) return null;
        return { name, pointsCount: pickNumber(item, 'points_count', 'points', 'count') };
      })
      .filter((item): item is CollectionInfo => item !== null)
      .sort((a, b) => a.name.localeCompare(b.name));
  }
  if (isRecord(raw)) {
    return Object.entries(raw)
      .map(([name, item]): CollectionInfo => {
        if (isRecord(item)) {
          return { name, pointsCount: pickNumber(item, 'points_count', 'points', 'count') };
        }
        return { name, pointsCount: asNumber(item) };
      })
      .sort((a, b) => a.name.localeCompare(b.name));
  }
  return [];
}

export function normalizeSystem(raw: unknown): SystemInfo {
  const root = recordOf(raw);
  return {
    version: pickString(root, 'version'),
    allowedAgents: toStringList(root.allowed_agents),
    deniedAgents: toStringList(root.denied_agents),
    collections: toStringList(root.collections),
    dbPath: pickString(root, 'db_path', 'sqlite_path'),
    model: normalizeModel(root.model),
    config: isRecord(root.config) ? root.config : undefined,
    raw: root,
  };
}

function normalizeAccess(raw: unknown): AccessSettings {
  const root = recordOf(raw);
  return {
    allowCidrs: toStringList(root.allow_cidrs),
    denyCidrs: toStringList(root.deny_cidrs),
    trustedProxies: toStringList(root.trusted_proxies),
  };
}

function normalizeTls(raw: unknown): TlsSettings {
  const root = recordOf(raw);
  return {
    enabled: Boolean(pickBoolean(root, 'enabled')),
    configured: Boolean(pickBoolean(root, 'configured')),
    certFile: pickString(root, 'cert_file'),
    keyFile: pickString(root, 'key_file'),
    clientCaFile: pickString(root, 'client_ca_file'),
    requireClientCert: Boolean(pickBoolean(root, 'require_client_cert')),
  };
}

export function normalizeSettings(raw: unknown): AdminSettings {
  const root = recordOf(raw);
  const auth = isRecord(root.auth) ? root.auth : {};
  return {
    version: pickString(root, 'version'),
    passwordSet: pickBoolean(auth, 'password_set'),
    sessionTtlSeconds: asNumber(auth.session_ttl_seconds),
    tls: normalizeTls(root.tls),
    access: normalizeAccess(root.access),
    raw: root,
  };
}

function formatDistinguishedName(value: unknown): string | undefined {
  if (typeof value === 'string') return value;
  if (Array.isArray(value)) {
    const parts = value
      .map((item) => {
        if (typeof item === 'string') return item;
        if (isRecord(item)) {
          const key = pickString(item, 'key', 'name');
          const val = pickString(item, 'value');
          if (key && val) return `${key}=${val}`;
        }
        return undefined;
      })
      .filter((item): item is string => Boolean(item));
    return parts.length ? parts.join(', ') : undefined;
  }
  if (isRecord(value)) {
    const preferred = ['CN', 'O', 'OU', 'C', 'ST', 'L', 'emailAddress'];
    const entries = Object.entries(value).map(([key, val]) => {
      if (Array.isArray(val)) return `${key}=${val.map(String).join(' + ')}`;
      return `${key}=${String(val)}`;
    });
    entries.sort((a, b) => {
      const aKey = a.split('=')[0];
      const bKey = b.split('=')[0];
      const aIndex = preferred.indexOf(aKey);
      const bIndex = preferred.indexOf(bKey);
      if (aIndex === -1 && bIndex === -1) return a.localeCompare(b);
      if (aIndex === -1) return 1;
      if (bIndex === -1) return -1;
      return aIndex - bIndex;
    });
    return entries.length ? entries.join(', ') : undefined;
  }
  return undefined;
}

export function normalizeCert(raw: unknown): CertInfo {
  const root = recordOf(raw);
  const nested = isRecord(root.cert) ? root.cert : root;
  const configuredValue = pickBoolean(nested, 'configured');
  const hasIdentity = Boolean(
    pickString(nested, 'subject', 'issuer', 'not_after', 'fingerprint_sha256'),
  );
  const configured = configuredValue ?? hasIdentity;
  const san = toStringList(nested.san ?? nested.subject_alt_names);
  const notAfter = firstDefined<number | string>(
    asNumber(nested.not_after),
    asString(nested.not_after),
  );
  const computedDays = getDaysRemaining(notAfter);
  const explicitExpired = pickBoolean(nested, 'is_expired');
  return {
    configured,
    subject: formatDistinguishedName(nested.subject),
    issuer: formatDistinguishedName(nested.issuer),
    san,
    notBefore: firstDefined<number | string>(asNumber(nested.not_before), asString(nested.not_before)),
    notAfter,
    fingerprintSha256: pickString(nested, 'fingerprint_sha256', 'fingerprint'),
    serialNumber: pickString(nested, 'serial_number', 'serial'),
    isExpired: explicitExpired ?? (computedDays !== undefined ? computedDays < 0 : undefined),
    daysRemaining: asNumber(nested.days_remaining) ?? computedDays,
    raw: root,
  };
}

// ---------------------------------------------------------------------------
// Agent access (2.4.0)
// ---------------------------------------------------------------------------

export function normalizeAgent(raw: unknown): AgentRecord {
  const root = recordOf(raw);
  const agentId = pickString(root, 'agent_id', 'id') ?? '';
  const tools = toStringList(root.tools);
  return {
    agent_id: agentId,
    display_name: pickString(root, 'display_name') ?? agentId,
    enabled: pickBoolean(root, 'enabled') ?? false,
    tools,
    tool_count: asNumber(root.tool_count) ?? tools.length,
    token_configured: pickBoolean(root, 'token_configured') ?? false,
    token_hint: pickString(root, 'token_hint') ?? '',
    created_at: asNumber(root.created_at),
    updated_at: asNumber(root.updated_at),
    raw: root,
  };
}

function normalizeAgentTemplate(raw: unknown): AgentTemplate | null {
  const root = recordOf(raw);
  const key = pickString(root, 'key');
  if (!key) return null;
  return {
    key,
    label: pickString(root, 'label') ?? key,
    tools: toStringList(root.tools),
  };
}

export function normalizeAgentsPayload(raw: unknown): AgentsPayload {
  const root = recordOf(raw);
  const agents = (Array.isArray(root.agents) ? root.agents : [])
    .filter(isRecord)
    .map(normalizeAgent)
    .filter((agent) => Boolean(agent.agent_id));
  const templates = (Array.isArray(root.templates) ? root.templates : [])
    .map(normalizeAgentTemplate)
    .filter((template): template is AgentTemplate => template !== null);
  const declaredCatalog = toStringList(root.tool_catalog);
  // Some 2.4.0 gateways omit the catalog; templates/agents are still a
  // truthful source for the picker, so derive the union rather than inventing
  // tool names.
  const toolCatalog = uniqueTrimmed([
    ...declaredCatalog,
    ...templates.flatMap((template) => template.tools),
    ...agents.flatMap((agent) => agent.tools),
  ]);
  return { agents, templates, toolCatalog };
}

export function normalizeAgentMutationResult(raw: unknown): AgentMutationResult {
  const root = recordOf(raw);
  if (!isRecord(root.agent)) throw new Error('Agent 接口响应缺少 agent 字段');
  const agent = normalizeAgent(root.agent);
  if (!agent.agent_id) throw new Error('Agent 接口响应缺少 agent_id');
  return { agent, token: pickString(root, 'token'), auditRecorded: root.audit_recorded === true };
}

// ---------------------------------------------------------------------------
// Structured runtime configuration (2.4.0)
// ---------------------------------------------------------------------------

const CONFIG_FIELD_TYPES: ReadonlySet<ConfigFieldType> = new Set([
  'readonly',
  'select',
  'bool',
  'int',
  'float',
  'list',
  'string',
  'secret',
]);

function normalizeConfigType(raw: string | undefined): ConfigFieldType {
  return raw && CONFIG_FIELD_TYPES.has(raw as ConfigFieldType)
    ? (raw as ConfigFieldType)
    : 'readonly';
}

function normalizeApplyMode(raw: string | undefined): ConfigApplyMode | undefined {
  if (raw === 'live' || raw === 'restart') return raw;
  return undefined;
}

export function normalizeConfigField(raw: unknown): ConfigField {
  const root = recordOf(raw);
  const key = pickString(root, 'key') ?? '';
  const type = normalizeConfigType(pickString(root, 'type'));
  const section = pickString(root, 'section') ?? '其他';
  return {
    key,
    section,
    label: pickString(root, 'label') ?? key,
    type,
    options: toStringList(root.options),
    min: asNumber(root.min),
    max: asNumber(root.max),
    nullable: pickBoolean(root, 'nullable') ?? false,
    apply: normalizeApplyMode(pickString(root, 'apply')),
    risk: pickBoolean(root, 'risk', 'risky') ?? false,
    help: pickString(root, 'help'),
    value: root.value,
    configured: pickBoolean(root, 'configured'),
    effective: root.effective,
    pending: pickBoolean(root, 'pending') ?? false,
    source: pickString(root, 'source') === 'override' ? 'override' : 'config',
    editable: pickBoolean(root, 'editable') ?? type !== 'readonly',
    raw: root,
  };
}

export function normalizeRuntimeConfig(raw: unknown): RuntimeConfig {
  const root = recordOf(raw);
  if (!Array.isArray(root.fields)) {
    throw new Error('配置接口返回格式无法识别（缺少 fields）');
  }
  const fields = root.fields
    .filter(isRecord)
    .map(normalizeConfigField)
    .filter((field) => Boolean(field.key));
  const declaredSections = toStringList(root.sections);
  const seen = new Set<string>();
  const sections: string[] = [];
  for (const section of [...declaredSections, ...fields.map((field) => field.section)]) {
    if (!section || seen.has(section)) continue;
    seen.add(section);
    sections.push(section);
  }
  return {
    version: asNumber(root.version),
    overridesPath: pickString(root, 'overrides_path'),
    fields,
    sections,
    generatedAt: asNumber(root.generated_at),
    raw: root,
  };
}

export function normalizeConfigUpdateResult(raw: unknown): ConfigUpdateResult {
  const root = recordOf(raw);
  let config: RuntimeConfig | undefined;
  if (isRecord(root.config) && Array.isArray(root.config.fields)) {
    try {
      config = normalizeRuntimeConfig(root.config);
    } catch {
      config = undefined;
    }
  }
  return {
    auditRecorded: root.audit_recorded === true,
    updated: toStringList(root.updated),
    restartRequired: toStringList(root.restart_required),
    config,
    raw: root,
  };
}

export function normalizeAgentImportResult(raw: unknown): {
  auditRecorded: boolean;
  created?: number;
  total?: number;
} {
  const root = recordOf(raw);
  return {
    auditRecorded: root.audit_recorded === true,
    created: asNumber(root.created),
    total: asNumber(root.total),
  };
}

/** Convenience display helper used by settings pages. */
export function certValidityText(cert: CertInfo): string {
  if (!cert.configured) return '未配置';
  const from = cert.notBefore ? formatDate(cert.notBefore) : '—';
  const to = cert.notAfter ? formatDate(cert.notAfter) : '—';
  return `${from} 至 ${to}`;
}

/** Parses a numeric epoch without losing sub-second precision. */
export function epochMs(value: unknown): number | undefined {
  return toEpochMs(value as number | string | null | undefined);
}
