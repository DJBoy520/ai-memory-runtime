import { Tag, Tooltip } from 'antd';
import type { ReactNode } from 'react';

export const MEMORY_STATUSES = [
  'ACTIVE',
  'PENDING_VERIFY',
  'CONFLICT',
  'HISTORICAL',
  'TEMPORARY',
  'DELETED',
] as const;

interface StatusMeta {
  label: string;
  color: string;
  description?: string;
}

export const MEMORY_STATUS_META: Record<string, StatusMeta> = {
  ACTIVE: { label: '生效', color: 'green', description: '当前可被检索和引用的有效记忆' },
  PENDING_VERIFY: { label: '待验证', color: 'gold', description: '等待人工或后续证据确认' },
  CONFLICT: { label: '冲突', color: 'red', description: '与现有记忆存在冲突，需要裁决' },
  HISTORICAL: { label: '历史', color: 'default', description: '已被新版本接替，仅保留追溯' },
  TEMPORARY: { label: '临时', color: 'blue', description: '短期有效，可能自动过期' },
  DELETED: { label: '已删除', color: 'default', description: '软删除，仅保留审计与恢复依据' },
};

export function normalizeStatusValue(status: string | undefined): string {
  return (status ?? '').trim().toUpperCase();
}

export function memoryStatusLabel(status: string | undefined): string {
  const key = normalizeStatusValue(status);
  return MEMORY_STATUS_META[key]?.label ?? (status || '未知');
}

export function MemoryStatusTag({ status }: { status?: string }) {
  const key = normalizeStatusValue(status);
  const meta = MEMORY_STATUS_META[key];
  if (!meta) return <Tag>{status || '未知'}</Tag>;
  return <Tag color={meta.color}>{meta.label}</Tag>;
}

export function HealthTag({ ok }: { ok?: boolean }) {
  if (ok === true) return <Tag color="green">正常</Tag>;
  if (ok === false) return <Tag color="red">异常</Tag>;
  return <Tag>未知</Tag>;
}

const MODEL_LOADED_STATES = new Set(['READY', 'LOADED', 'READY_FOR_INFERENCE', 'ONLINE']);

export function modelIsLoaded(state: string | undefined): boolean | undefined {
  if (!state) return undefined;
  const normalized = state.trim().toUpperCase();
  if (MODEL_LOADED_STATES.has(normalized)) return true;
  if (['UNLOADED', 'IDLE', 'STOPPED', 'UNLOADING'].includes(normalized)) return false;
  return undefined;
}

export function ModelStateTag({ state, ok }: { state?: string; ok?: boolean }) {
  const loaded = modelIsLoaded(state);
  if (state) {
    const color = ok === false ? 'red' : loaded === true ? 'green' : loaded === false ? 'default' : 'blue';
    const label = loaded === true ? '已加载' : loaded === false ? '未加载' : state;
    return <Tag color={color}>{label}</Tag>;
  }
  return <HealthTag ok={ok} />;
}

const OPERATION_LABELS: Record<string, { label: string; color: string }> = {
  EXTRACT: { label: '提取', color: 'blue' },
  UPDATE: { label: '更新', color: 'purple' },
  MERGE: { label: '合并', color: 'cyan' },
  SUPERSEDE: { label: '接替', color: 'orange' },
  LINK: { label: '关联', color: 'geekblue' },
  ARCHIVE: { label: '归档', color: 'default' },
};

export function OperationTag({ operation }: { operation?: string }) {
  const key = (operation ?? '').toUpperCase();
  const meta = OPERATION_LABELS[key];
  if (!meta) return <Tag>{operation || '—'}</Tag>;
  return (
    <Tag color={meta.color}>
      {meta.label}
      <span className="tag-raw">{operation}</span>
    </Tag>
  );
}

const OUTBOX_STATUS_LABELS: Record<string, { label: string; color: string }> = {
  pending: { label: '等待同步', color: 'gold' },
  processing: { label: '同步中', color: 'blue' },
  done: { label: '已同步', color: 'green' },
  dead_letter: { label: '同步失败', color: 'red' },
  failed: { label: '同步失败', color: 'red' },
};

export function OutboxStatusTag({ status }: { status?: string }) {
  const key = (status ?? '').toLowerCase();
  const meta = OUTBOX_STATUS_LABELS[key];
  if (!meta) return <Tag>{status || '—'}</Tag>;
  return (
    <Tooltip title={`内部状态：${status}`}>
      <Tag color={meta.color}>{meta.label}</Tag>
    </Tooltip>
  );
}

const CANDIDATE_STATE_LABELS: Record<string, { label: string; color: string }> = {
  PROPOSED: { label: '待审核', color: 'blue' },
  APPROVED: { label: '已批准', color: 'green' },
  APPLIED: { label: '已应用', color: 'green' },
  REJECTED: { label: '已拒绝', color: 'red' },
  INVALID_EVIDENCE: { label: '证据无效', color: 'red' },
};

export function CandidateStateTag({ state }: { state?: string }) {
  const key = (state ?? '').toUpperCase();
  const meta = CANDIDATE_STATE_LABELS[key];
  if (!meta) return <Tag>{state || '未知'}</Tag>;
  return <Tag color={meta.color}>{meta.label}</Tag>;
}

export function SessionStatusTag({ status }: { status?: string }) {
  const key = (status ?? '').toLowerCase();
  if (key === 'active') return <Tag color="green">进行中</Tag>;
  if (key === 'closed' || key === 'ended') return <Tag>已结束</Tag>;
  return <Tag>{status || '—'}</Tag>;
}

const ROLE_LABELS: Record<string, { label: string; color: string }> = {
  user: { label: '用户', color: 'blue' },
  assistant: { label: '助手', color: 'green' },
  system: { label: '系统', color: 'default' },
  tool: { label: '工具', color: 'purple' },
};

export function RoleTag({ role }: { role?: string }) {
  const key = (role ?? '').toLowerCase();
  const meta = ROLE_LABELS[key];
  if (!meta) return <Tag>{role || '—'}</Tag>;
  return <Tag color={meta.color}>{meta.label}</Tag>;
}

export function SourceTag({ source }: { source?: string }) {
  if (source === 'admin') return <Tag color="purple">管理端</Tag>;
  if (source === 'memory') return <Tag color="blue">记忆</Tag>;
  return <Tag>{source || '—'}</Tag>;
}

export function SimpleTag({ children, color }: { children: ReactNode; color?: string }) {
  return <Tag color={color}>{children}</Tag>;
}
