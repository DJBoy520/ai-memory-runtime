/** Small, dependency-free helpers shared by pages and normalizers. */

import type { Timestamp } from './types';

export function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

export function getPath(source: unknown, path: string): unknown {
  if (!isRecord(source)) return undefined;
  let current: unknown = source;
  for (const segment of path.split('.')) {
    if (!isRecord(current)) return undefined;
    current = current[segment];
  }
  return current;
}

export function firstDefined<T>(...values: Array<T | undefined | null>): T | undefined {
  for (const value of values) {
    if (value !== undefined && value !== null) return value;
  }
  return undefined;
}

export function pickValue(source: unknown, ...paths: string[]): unknown {
  for (const path of paths) {
    const value = getPath(source, path);
    if (value !== undefined && value !== null && value !== '') return value;
  }
  return undefined;
}

export function pickString(source: unknown, ...paths: string[]): string | undefined {
  const value = pickValue(source, ...paths);
  if (typeof value === 'string') return value;
  if (typeof value === 'number' && Number.isFinite(value)) return String(value);
  return undefined;
}

export function pickNumber(source: unknown, ...paths: string[]): number | undefined {
  const value = pickValue(source, ...paths);
  if (typeof value === 'number' && Number.isFinite(value)) return value;
  if (typeof value === 'string' && value.trim() !== '') {
    const parsed = Number(value);
    if (Number.isFinite(parsed)) return parsed;
  }
  return undefined;
}

export function pickBoolean(source: unknown, ...paths: string[]): boolean | undefined {
  const value = pickValue(source, ...paths);
  if (typeof value === 'boolean') return value;
  if (typeof value === 'number') return value !== 0;
  if (typeof value === 'string') {
    const lowered = value.trim().toLowerCase();
    if (['true', '1', 'yes', 'ok', 'healthy'].includes(lowered)) return true;
    if (['false', '0', 'no', 'down', 'unhealthy'].includes(lowered)) return false;
  }
  return undefined;
}

export function asNumber(value: unknown): number | undefined {
  if (typeof value === 'number' && Number.isFinite(value)) return value;
  if (typeof value === 'string' && value.trim() !== '') {
    const parsed = Number(value);
    if (Number.isFinite(parsed)) return parsed;
  }
  return undefined;
}

export function asString(value: unknown): string | undefined {
  if (typeof value === 'string') return value;
  if (typeof value === 'number' && Number.isFinite(value)) return String(value);
  return undefined;
}

export function parseJsonValue(value: unknown): unknown {
  if (typeof value !== 'string') return value;
  const trimmed = value.trim();
  if (!trimmed) return value;
  if (!(trimmed.startsWith('{') || trimmed.startsWith('[') || trimmed === 'null' || trimmed === 'true' || trimmed === 'false')) {
    return value;
  }
  try {
    return JSON.parse(trimmed) as unknown;
  } catch {
    return value;
  }
}

/** Coerces arrays / JSON-array strings / single values into a string list. */
export function toStringList(value: unknown): string[] {
  const parsed = parseJsonValue(value);
  if (Array.isArray(parsed)) {
    return parsed
      .map((item) => {
        if (typeof item === 'string') return item;
        if (typeof item === 'number') return String(item);
        return undefined;
      })
      .filter((item): item is string => Boolean(item));
  }
  if (typeof parsed === 'string' && parsed.trim()) return [parsed.trim()];
  return [];
}

export function uniqueTrimmed(values: string[]): string[] {
  const seen = new Set<string>();
  const result: string[] = [];
  for (const value of values) {
    const trimmed = value.trim();
    if (!trimmed || seen.has(trimmed)) continue;
    seen.add(trimmed);
    result.push(trimmed);
  }
  return result;
}

export function parseMultiline(value: string | undefined | null): string[] {
  if (!value) return [];
  return uniqueTrimmed(value.split(/\r?\n/));
}

export function truncate(value: string | undefined, max = 120): string {
  if (!value) return '';
  if (value.length <= max) return value;
  return `${value.slice(0, Math.max(0, max - 1))}…`;
}

/** Converts epoch seconds / milliseconds / ISO strings into milliseconds. */
export function toEpochMs(value: Timestamp): number | undefined {
  if (value === null || value === undefined || value === '') return undefined;
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) return undefined;
    return Math.abs(value) < 1e11 ? value * 1000 : value;
  }
  const trimmed = value.trim();
  if (!trimmed) return undefined;
  if (/^-?\d+(\.\d+)?$/.test(trimmed)) {
    const numeric = Number(trimmed);
    if (!Number.isFinite(numeric)) return undefined;
    return Math.abs(numeric) < 1e11 ? numeric * 1000 : numeric;
  }
  const parsed = Date.parse(trimmed);
  return Number.isNaN(parsed) ? undefined : parsed;
}

export function toEpochSeconds(value: Timestamp): number | undefined {
  const ms = toEpochMs(value);
  return ms === undefined ? undefined : Math.floor(ms / 1000);
}

const DATE_TIME_FORMATTER = new Intl.DateTimeFormat('zh-CN', {
  year: 'numeric',
  month: '2-digit',
  day: '2-digit',
  hour: '2-digit',
  minute: '2-digit',
  second: '2-digit',
  hour12: false,
});

export function formatDateTime(value: Timestamp): string {
  const ms = toEpochMs(value);
  if (ms === undefined) return '—';
  return DATE_TIME_FORMATTER.format(new Date(ms)).replace(/\//g, '-');
}

export function formatDate(value: Timestamp): string {
  const ms = toEpochMs(value);
  if (ms === undefined) return '—';
  return new Intl.DateTimeFormat('zh-CN', {
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
  })
    .format(new Date(ms))
    .replace(/\//g, '-');
}

export function formatRelativeTime(value: Timestamp): string {
  const ms = toEpochMs(value);
  if (ms === undefined) return '—';
  const diffSeconds = Math.round((Date.now() - ms) / 1000);
  const future = diffSeconds < 0;
  const seconds = Math.abs(diffSeconds);
  let text: string;
  if (seconds < 45) text = '刚刚';
  else if (seconds < 3600) text = `${Math.floor(seconds / 60)} 分钟`;
  else if (seconds < 86400) text = `${Math.floor(seconds / 3600)} 小时`;
  else if (seconds < 86400 * 30) text = `${Math.floor(seconds / 86400)} 天`;
  else if (seconds < 86400 * 365) text = `${Math.floor(seconds / (86400 * 30))} 个月`;
  else text = `${Math.floor(seconds / (86400 * 365))} 年`;
  if (text === '刚刚') return text;
  return future ? `${text}后` : `${text}前`;
}

export function formatDuration(seconds: number | undefined | null): string {
  if (seconds === undefined || seconds === null || !Number.isFinite(seconds) || seconds < 0) return '—';
  if (seconds < 60) return `${Math.round(seconds)} 秒`;
  if (seconds < 3600) {
    const minutes = Math.floor(seconds / 60);
    const rest = Math.round(seconds % 60);
    return rest ? `${minutes} 分 ${rest} 秒` : `${minutes} 分钟`;
  }
  if (seconds < 86400) {
    const hours = Math.floor(seconds / 3600);
    const minutes = Math.floor((seconds % 3600) / 60);
    return minutes ? `${hours} 小时 ${minutes} 分` : `${hours} 小时`;
  }
  const days = Math.floor(seconds / 86400);
  const hours = Math.floor((seconds % 86400) / 3600);
  return hours ? `${days} 天 ${hours} 小时` : `${days} 天`;
}

export function formatUptime(seconds: number | undefined): string {
  return formatDuration(seconds);
}

export function formatPercent(ratio: number | undefined | null, digits = 1): string {
  if (ratio === undefined || ratio === null || !Number.isFinite(ratio)) return '—';
  const percent = Math.abs(ratio) <= 1 ? ratio * 100 : ratio;
  const clamped = Math.min(100, Math.max(0, percent));
  return `${clamped.toFixed(digits).replace(/\.0$/, '')}%`;
}

export function toPercent(ratio: number | undefined | null): number | undefined {
  if (ratio === undefined || ratio === null || !Number.isFinite(ratio)) return undefined;
  const percent = Math.abs(ratio) <= 1 ? ratio * 100 : ratio;
  return Math.min(100, Math.max(0, percent));
}

export function formatBytes(bytes: number | undefined | null): string {
  if (bytes === undefined || bytes === null || !Number.isFinite(bytes) || bytes < 0) return '—';
  const units = ['B', 'KiB', 'MiB', 'GiB', 'TiB'];
  let value = bytes;
  let unit = 0;
  while (value >= 1024 && unit < units.length - 1) {
    value /= 1024;
    unit += 1;
  }
  const digits = value >= 100 || unit === 0 ? 0 : 1;
  return `${value.toFixed(digits)} ${units[unit]}`;
}

export function shortId(value: string | undefined, head = 10, tail = 6): string {
  if (!value) return '—';
  if (value.length <= head + tail + 1) return value;
  return `${value.slice(0, head)}…${value.slice(-tail)}`;
}

export function prettyJson(value: unknown): string {
  const parsed = parseJsonValue(value);
  if (parsed === undefined || parsed === null || parsed === '') return '—';
  if (typeof parsed === 'string') return parsed;
  try {
    return JSON.stringify(parsed, null, 2);
  } catch {
    return String(parsed);
  }
}

export function getDaysRemaining(value: Timestamp): number | undefined {
  const ms = toEpochMs(value);
  if (ms === undefined) return undefined;
  return Math.ceil((ms - Date.now()) / 86_400_000);
}

export function isAbortError(error: unknown): boolean {
  return error instanceof DOMException && error.name === 'AbortError';
}

/** Clipboard helper with a fallback for non-secure (plain HTTP) admin hosts. */
export async function copyTextToClipboard(text: string): Promise<boolean> {
  try {
    if (navigator.clipboard && window.isSecureContext) {
      await navigator.clipboard.writeText(text);
      return true;
    }
  } catch {
    // Fall through to the legacy path.
  }
  try {
    const textarea = document.createElement('textarea');
    textarea.value = text;
    textarea.setAttribute('readonly', '');
    textarea.style.position = 'fixed';
    textarea.style.opacity = '0';
    textarea.style.pointerEvents = 'none';
    document.body.appendChild(textarea);
    textarea.select();
    const copied = document.execCommand('copy');
    document.body.removeChild(textarea);
    return copied;
  } catch {
    return false;
  }
}
