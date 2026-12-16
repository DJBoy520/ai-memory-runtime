/** Shared API and view-model types for the AMR admin console. */

export type JsonRecord = Record<string, unknown>;
export type Timestamp = number | string | null | undefined;

export interface AuthLoginResponse {
  csrf_token?: string | null;
}

export interface AuthMeResponse {
  authenticated?: boolean;
  csrf_token?: string | null;
}

export interface HealthInfo {
  ok?: boolean;
  path?: string;
  url?: string;
  sizeBytes?: number;
  error?: string | null;
}

export interface ModelInfo {
  state?: string;
  ok?: boolean;
  name?: string;
  device?: string;
  error?: string | null;
}

export interface OutboxSummary {
  total?: number;
  /** Raw `by_status` map from the daemon (pending / done / dead_letter). */
  counts: Record<string, number>;
  pending?: number;
  done?: number;
  deadLetter?: number;
  oldestPendingAt?: number;
  oldestPendingAgeSeconds?: number;
}

export interface Overview {
  backup?: { state: string; lastSuccess?: number; memories?: number; collections?: number };
  version?: string;
  generatedAt?: number;
  uptimeSeconds?: number;
  degraded: string[];
  sqlite?: HealthInfo;
  qdrant?: HealthInfo;
  model?: ModelInfo;
  memoryTotal?: number;
  memoryByStatus: Record<string, number>;
  memoryByProject: Record<string, number>;
  candidatesPending?: number;
  outbox: OutboxSummary;
  sessionCount?: number;
  messageCount?: number;
  dbSizeBytes?: number;
  raw: JsonRecord;
}

export interface ProjectSummary {
  projectId: string;
  memoryCount?: number;
  sessionCount?: number;
}

export interface MemoryRecord {
  memory_id: string;
  project_id?: string;
  type?: string;
  status?: string;
  version?: number;
  /** Full content (detail endpoint); absent on list rows. */
  content?: string;
  /** 240-character preview returned by the list endpoint. */
  content_snippet?: string;
  content_length?: number;
  content_truncated?: boolean;
  source_agent?: string;
  collection_name?: string;
  projection_class?: string;
  projection_revision?: number;
  created_at?: number;
  updated_at?: number;
  valid_from?: number;
  valid_to?: number | null;
  validity_type?: string;
  confidence?: number;
  importance?: number;
  mention_count?: number;
  subject?: string;
  predicate?: string;
  object?: string | null;
  superseded_by?: string | null;
  superseded_at?: number | null;
  previous_version_id?: string | null;
  root_memory_id?: string | null;
  protection_level?: string;
  scope?: string;
  conflict_policy?: string;
  created_by_agent?: string;
  updated_by_agent?: string;
  source_refs?: string[];
  conflicts_with?: string[];
  content_hash?: string;
  qdrant_point_id?: string;
  curation_batch_id?: string | null;
  last_reconciled_at?: number | null;
  deleted_at?: number | null;
  deleted_by?: string | null;
  deletion_reason?: string | null;
  raw: JsonRecord;
}

export interface MemoryRevision {
  id?: number;
  memory_id?: string;
  version?: number;
  content?: string;
  updated_by_agent?: string;
  updated_at?: number;
  change_reason?: string | null;
  raw: JsonRecord;
}

export interface EvidenceMessage {
  message_id?: string;
  session_id?: string;
  evidence_strength?: number;
  linked_at?: number;
  role?: string;
  content?: string;
  content_truncated?: boolean;
  original_characters?: number;
  sequence?: number;
  source_type?: string;
  created_at?: number;
  raw: JsonRecord;
}

export interface AuditEntry {
  source?: string;
  id?: number | string;
  memory_id?: string | null;
  target?: string | null;
  actor?: string;
  action?: string;
  detail?: unknown;
  created_at?: number | string;
  raw: JsonRecord;
}

export interface MemoryDetail {
  memory: MemoryRecord;
  revisions: MemoryRevision[];
  evidence: EvidenceMessage[];
  audit: AuditEntry[];
}

export interface Paged<T> {
  items: T[];
  total: number;
  /** False when the endpoint returned rows without a trustworthy total. */
  totalKnown: boolean;
  limit: number;
  offset: number;
}

export interface Candidate {
  candidate_id: string;
  project_id?: string;
  session_id?: string;
  operation?: string;
  target_memory?: MemoryRecord | null;
  content?: string;
  evidence_source_ids: string[];
  evidence_messages: EvidenceMessage[];
  evidence_digest?: string;
  extracted_spans: unknown[];
  state?: string;
  llm_confidence?: number | null;
  confidence?: number | null;
  created_at?: number;
  rationale?: string | null;
  model_name?: string | null;
  prompt_version?: string | null;
  omitted_evidence_messages?: number;
  raw: JsonRecord;
}

export interface CandidatePage extends Paged<Candidate> {
  resultsTruncated: boolean;
}

export interface DeadLetter {
  id: number;
  target_collection?: string;
  memory_id?: string;
  projection_revision?: number;
  retry_count?: number;
  last_error?: string | null;
  dead_letter_at?: number;
  raw: JsonRecord;
}

export interface SessionSummary {
  session_id: string;
  agent_id?: string;
  project_id?: string;
  started_at?: number;
  ended_at?: number | null;
  message_count?: number;
  status?: string;
  raw: JsonRecord;
}

export interface SessionMessage {
  message_id: string;
  role?: string;
  content?: string;
  content_hash?: string;
  sequence?: number;
  timestamp?: number;
  raw: JsonRecord;
}

export interface SessionCheckpoint {
  checkpoint_id?: string;
  session_id?: string;
  agent_id?: string;
  project_id?: string;
  completed: string[];
  in_progress: string[];
  next_steps: string[];
  context: unknown;
  created_at?: number;
  updated_at?: number;
  raw: JsonRecord;
}

export interface SessionDetail {
  session: SessionSummary;
  messages: SessionMessage[];
  messageCount?: number;
  messagesTruncated: boolean;
  checkpoints: SessionCheckpoint[];
}

export interface CollectionInfo {
  name: string;
  pointsCount?: number;
}

export interface SystemInfo {
  version?: string;
  allowedAgents: string[];
  deniedAgents: string[];
  collections: string[];
  dbPath?: string;
  model?: ModelInfo;
  config?: JsonRecord;
  raw: JsonRecord;
}

export interface AccessSettings {
  allowCidrs: string[];
  denyCidrs: string[];
  trustedProxies: string[];
}

export interface TlsSettings {
  enabled: boolean;
  configured: boolean;
  certFile?: string;
  keyFile?: string;
  clientCaFile?: string;
  requireClientCert: boolean;
}

export interface AdminSettings {
  version?: string;
  passwordSet?: boolean;
  sessionTtlSeconds?: number;
  tls: TlsSettings;
  access: AccessSettings;
  raw: JsonRecord;
}

export interface CertInfo {
  configured: boolean;
  subject?: string;
  issuer?: string;
  san: string[];
  notBefore?: string | number;
  notAfter?: string | number;
  fingerprintSha256?: string;
  serialNumber?: string;
  isExpired?: boolean;
  daysRemaining?: number;
  raw: JsonRecord;
}

export interface TlsUpdateResult {
  restart_required?: boolean;
  configured?: boolean;
  subject?: string;
  issuer?: string;
  san?: string[];
  not_before?: string | number;
  not_after?: string | number;
  fingerprint_sha256?: string;
}

export interface ReplayResult {
  status?: string;
  replayed_count?: number;
  task_ids?: number[];
}

export interface MutationResult extends JsonRecord {
  memory_id?: string;
  version?: number;
  status?: string;
  current_status?: string;
  previous_status?: string;
  projection_status?: string;
  projection_revision?: number;
}

export interface AccessUpdateResult extends JsonRecord {
  allow_cidrs?: string[];
  deny_cidrs?: string[];
  trusted_proxies?: string[];
}

// ---------------------------------------------------------------------------
// 2.4.0: agent access registry
// ---------------------------------------------------------------------------

export interface AgentRecord {
  agent_id: string;
  display_name: string;
  enabled: boolean;
  tools: string[];
  tool_count: number;
  token_configured: boolean;
  /** Last four characters only; the full token is never returned. */
  token_hint: string;
  created_at?: number;
  updated_at?: number;
  raw: JsonRecord;
}

export interface AgentTemplate {
  key: string;
  label: string;
  tools: string[];
}

export interface AgentsPayload {
  agents: AgentRecord[];
  templates: AgentTemplate[];
  toolCatalog: string[];
}

export interface AgentCreatePayload {
  agent_id: string;
  display_name?: string;
  tools: string[];
  enabled: boolean;
  token?: string;
}

export interface AgentUpdatePayload {
  display_name?: string;
  tools?: string[];
  enabled?: boolean;
  /** Optional replacement token; omitted/empty means keep the current one. */
  token?: string;
}

export interface AgentMutationResult {
  auditRecorded?: boolean;
  agent: AgentRecord;
  /** Returned only by create/rotate; displayed once and never persisted. */
  token?: string;
}

export interface AgentImportResult {
  auditRecorded?: boolean;
  created?: number;
  total?: number;
}

// ---------------------------------------------------------------------------
// 2.4.0: structured runtime configuration
// ---------------------------------------------------------------------------

export type ConfigFieldType =
  | 'readonly'
  | 'select'
  | 'bool'
  | 'int'
  | 'float'
  | 'list'
  | 'string'
  | 'secret';

export type ConfigApplyMode = 'live' | 'restart';

export interface ConfigField {
  key: string;
  section: string;
  label: string;
  type: ConfigFieldType;
  options: string[];
  min?: number;
  max?: number;
  nullable: boolean;
  apply?: ConfigApplyMode;
  risk: boolean;
  help?: string;
  value: unknown;
  configured?: boolean;
  effective: unknown;
  pending: boolean;
  source: 'config' | 'override';
  editable: boolean;
  raw: JsonRecord;
}

export interface RuntimeConfig {
  version?: number;
  overridesPath?: string;
  fields: ConfigField[];
  sections: string[];
  generatedAt?: number;
  raw: JsonRecord;
}

export interface ConfigUpdateResult {
  auditRecorded?: boolean;
  updated: string[];
  restartRequired: string[];
  /** Present in the 2.4.0 daemon response; used to refresh controls at once. */
  config?: RuntimeConfig;
  raw: JsonRecord;
}
