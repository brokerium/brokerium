// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import type { OperationPlan } from '../../api/types';
import type { Availability } from '../../lib/capabilities';
import type {
  CatalogKey,
  ConfigurationKey,
  ConfigurationProblem,
  CurrentValue,
  DefaultHeaps,
  DesiredConfiguration,
  LogLimits,
  UpdateMode,
} from '../api/configuration';

/** Heap options as the form edits them: the sizes of -Xms and -Xmx, such as 1g. */
export interface HeapForm {
  xms: string;
  xmx: string;
}

/** The limits of the Kafka logs as the form edits them; an empty field stands for its default. */
export interface LoggingForm {
  maxAgeDays: string;
  maxFiles: string;
}

/** The values of the Configuration tab; an empty value stands for the default. */
export interface ConfigurationForm {
  cluster: Record<string, string>;
  /** Values of single brokers, by node id. */
  brokers: Record<string, Record<string, string>>;
  brokerHeap: HeapForm;
  controllerHeap: HeapForm;
  logging: LoggingForm;
}

/** The limits of the Kafka logs when the configuration sets none. */
export const DEFAULT_LOG_LIMITS: LogLimits = { maxAgeDays: 7, maxFiles: 100 };

/** Bounds of the limits that the agents accept. */
export const MAX_LOG_AGE_DAYS = 3650;
export const MAX_LOG_FILES = 10000;

/** The limits a configuration applies. */
export function effectiveLogging(logging: LogLimits | null | undefined): LogLimits {
  return logging ?? DEFAULT_LOG_LIMITS;
}

function sameLogging(a: LogLimits | null | undefined, b: LogLimits | null | undefined): boolean {
  const x = effectiveLogging(a);
  const y = effectiveLogging(b);
  return x.maxAgeDays === y.maxAgeDays && x.maxFiles === y.maxFiles;
}

/** Why a limit of the form cannot be used; undefined for an empty field or a whole number in range. */
function limitError(raw: string, max: number, what: string): string | undefined {
  const v = raw.trim();
  if (v === '') return undefined;
  if (!/^[0-9]+$/.test(v) || Number(v) < 1 || Number(v) > max) return `Keep 1 to ${max} ${what}`;
  return undefined;
}

/** Why the limits of the form cannot be used. */
export function loggingError(form: LoggingForm): string | undefined {
  return limitError(form.maxAgeDays, MAX_LOG_AGE_DAYS, 'days') ?? limitError(form.maxFiles, MAX_LOG_FILES, 'rolled files of each log');
}

/** The limits the form stands for: empty fields take their default, and the defaults are null. */
export function loggingFromForm(form: LoggingForm): LogLimits | null {
  const days = form.maxAgeDays.trim();
  const files = form.maxFiles.trim();
  const out: LogLimits = {
    maxAgeDays: days === '' ? DEFAULT_LOG_LIMITS.maxAgeDays : Number(days),
    maxFiles: files === '' ? DEFAULT_LOG_LIMITS.maxFiles : Number(files),
  };
  return sameLogging(out, null) ? null : out;
}

/** Reads heap options such as "-Xms1g -Xmx2g". */
export function parseHeap(heap: string): HeapForm {
  const out: HeapForm = { xms: '', xmx: '' };
  for (const option of heap.trim().split(/\s+/)) {
    if (option.startsWith('-Xms')) out.xms = option.slice(4);
    if (option.startsWith('-Xmx')) out.xmx = option.slice(4);
  }
  return out;
}

/** Whether two heap options set the same sizes: the settings of a cluster may name -Xmx first. */
export function sameHeap(a: string, b: string): boolean {
  const x = parseHeap(a);
  const y = parseHeap(b);
  return x.xms === y.xms && x.xmx === y.xmx;
}

/** Writes heap options; empty when the form leaves both sizes to the default. */
export function formatHeap(heap: HeapForm): string {
  const xms = heap.xms.trim();
  const xmx = heap.xmx.trim();
  if (!xms && !xmx) return '';
  return `-Xms${xms} -Xmx${xmx}`;
}

const SIZE = /^([1-9][0-9]*)([kKmMgG]?)$/;

/** Bytes of a heap size such as 512m; undefined for anything else. */
export function heapBytes(size: string): number | undefined {
  const m = SIZE.exec(size.trim());
  if (!m) return undefined;
  const unit = { '': 1, k: 2 ** 10, m: 2 ** 20, g: 2 ** 30 }[m[2].toLowerCase()] ?? 1;
  return Number(m[1]) * unit;
}

/** Why heap sizes cannot be used: both or neither, valid sizes, -Xms not above -Xmx, -Xmx of at least 256m. */
export function heapError(heap: HeapForm): string | undefined {
  const xms = heap.xms.trim();
  const xmx = heap.xmx.trim();
  if (!xms && !xmx) return undefined;
  if (!xms || !xmx) return 'Set both the initial and the maximum heap, for example 1g and 1g';
  const low = heapBytes(xms);
  const high = heapBytes(xmx);
  if (low === undefined || high === undefined) return 'Sizes are numbers with k, m or g, such as 512m';
  if (low > high) return 'The initial heap is larger than the maximum';
  if (high < 256 * 2 ** 20) return 'The maximum heap must be at least 256m';
  return undefined;
}

export function formFromDesired(desired: DesiredConfiguration): ConfigurationForm {
  const brokers: Record<string, Record<string, string>> = {};
  for (const [id, values] of Object.entries(desired.brokers ?? {})) brokers[id] = { ...values };
  return {
    cluster: { ...(desired.cluster ?? {}) },
    brokers,
    brokerHeap: parseHeap(desired.brokerHeap),
    controllerHeap: parseHeap(desired.controllerHeap),
    logging: desired.logging
      ? { maxAgeDays: String(desired.logging.maxAgeDays), maxFiles: String(desired.logging.maxFiles) }
      : { maxAgeDays: '', maxFiles: '' },
  };
}

function trimmedValues(values: Record<string, string>): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [key, value] of Object.entries(values)) {
    const v = value.trim();
    if (v !== '') out[key] = v;
  }
  return out;
}

/** The configuration the form stands for: trimmed values, without empty ones. */
export function desiredFromForm(form: ConfigurationForm): DesiredConfiguration {
  const brokers: Record<string, Record<string, string>> = {};
  for (const [id, values] of Object.entries(form.brokers)) {
    const kept = trimmedValues(values);
    if (Object.keys(kept).length > 0) brokers[id] = kept;
  }
  return {
    cluster: trimmedValues(form.cluster),
    brokers,
    brokerHeap: formatHeap(form.brokerHeap),
    controllerHeap: formatHeap(form.controllerHeap),
    logging: loggingFromForm(form.logging),
  };
}

function sameValues(a: Record<string, string>, b: Record<string, string>): boolean {
  const keys = Object.keys(a);
  return keys.length === Object.keys(b).length && keys.every((k) => b[k] === a[k]);
}

export function sameDesired(a: DesiredConfiguration, b: DesiredConfiguration): boolean {
  const ids = new Set([...Object.keys(a.brokers ?? {}), ...Object.keys(b.brokers ?? {})]);
  return (
    sameValues(a.cluster ?? {}, b.cluster ?? {}) &&
    [...ids].every((id) => sameValues(a.brokers?.[id] ?? {}, b.brokers?.[id] ?? {})) &&
    sameHeap(a.brokerHeap, b.brokerHeap) &&
    sameHeap(a.controllerHeap, b.controllerHeap) &&
    sameLogging(a.logging, b.logging)
  );
}

/** Keys whose value differs between two configurations, for the cluster and for single brokers. */
export function changedKeys(a: DesiredConfiguration, b: DesiredConfiguration): string[] {
  const out = new Set<string>();
  const compare = (x: Record<string, string>, y: Record<string, string>, label: (k: string) => string) => {
    for (const k of new Set([...Object.keys(x), ...Object.keys(y)])) if (x[k] !== y[k]) out.add(label(k));
  };
  compare(a.cluster ?? {}, b.cluster ?? {}, (k) => k);
  for (const id of new Set([...Object.keys(a.brokers ?? {}), ...Object.keys(b.brokers ?? {})])) {
    compare(a.brokers?.[id] ?? {}, b.brokers?.[id] ?? {}, (k) => `${k} (broker ${id})`);
  }
  if (!sameHeap(a.brokerHeap, b.brokerHeap)) out.add('heap of the brokers');
  if (!sameHeap(a.controllerHeap, b.controllerHeap)) out.add('heap of the controllers');
  if (!sameLogging(a.logging, b.logging)) out.add('limits of the Kafka logs');
  return [...out].sort();
}

const INTEGER_BITS: Record<string, bigint> = { short: 16n, int: 32n, long: 64n };
const CLASS_NAME = /^[A-Za-z_$][A-Za-z0-9_$]*(\.[A-Za-z_$][A-Za-z0-9_$]*)*$/;

/** Why a value does not fit the type of its key, as the server checks it; undefined when it fits. */
export function valueError(key: Pick<CatalogKey, 'type'>, raw: string): string | undefined {
  const value = raw.trim();
  if (value === '') return undefined;
  if (value.includes('\\')) return 'server.properties reads \\ as an escape, so values cannot contain it';
  // eslint-disable-next-line no-control-regex
  if (/[\u0000-\u001f\u007f]/.test(value)) return 'Control characters are not allowed';
  const bits = INTEGER_BITS[key.type];
  if (bits !== undefined) {
    if (!/^-?[0-9]+$/.test(value)) return 'A whole number';
    const n = BigInt(value);
    const limit = 1n << (bits - 1n);
    return n < -limit || n >= limit ? `A whole number from ${-limit} to ${limit - 1n}` : undefined;
  }
  switch (key.type) {
    case 'boolean':
      return /^(true|false)$/i.test(value) ? undefined : 'true or false';
    case 'double':
      return Number.isFinite(Number(value)) ? undefined : 'A number such as 0.5';
    case 'list':
      return value.split(',').some((item) => item.trim() === '') ? 'The list has an empty item' : undefined;
    case 'class':
      return CLASS_NAME.test(value) ? undefined : 'The name of a Java class such as org.example.Policy';
    default:
      return undefined;
  }
}

/** The messages of values that the server would refuse, by key and by "key@broker". */
export function formErrors(form: ConfigurationForm, keys: ReadonlyMap<string, ConfigurationKey>): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [name, value] of Object.entries(form.cluster)) {
    const key = keys.get(name);
    const err = key && valueError(key, value);
    if (err) out[name] = err;
  }
  for (const [id, values] of Object.entries(form.brokers)) {
    for (const [name, value] of Object.entries(values)) {
      const key = keys.get(name);
      const err = key && valueError(key, value);
      if (err) out[`${name}@${id}`] = `broker ${id}: ${err}`;
    }
  }
  const brokerHeap = heapError(form.brokerHeap);
  if (brokerHeap) out.brokerHeap = brokerHeap;
  const controllerHeap = heapError(form.controllerHeap);
  if (controllerHeap) out.controllerHeap = controllerHeap;
  const logging = loggingError(form.logging);
  if (logging) out.logging = logging;
  return out;
}

/** The record without a field, the same record when it has none. */
export function without(record: Record<string, string>, field: string): Record<string, string> {
  if (!(field in record)) return record;
  const out = { ...record };
  delete out[field];
  return out;
}

/** Where the default heaps come from, in the words of the Configuration tab. */
export function heapSourceLabel(source: DefaultHeaps['source']): string {
  switch (source) {
    case 'lab':
      return 'value of the lab of Docker clusters';
    case undefined:
      return 'default of kafka-server-start.sh';
    default: {
      const exhaustive: never = source;
      return exhaustive;
    }
  }
}

/** A message of the server, which continues a sentence there, as a sentence of its own. */
export function sentence(message: string): string {
  return message.charAt(0).toUpperCase() + message.slice(1);
}

/** Whether the form may set a key, and why not. */
export function keyAvailability(key: ConfigurationKey, staticAllowed: boolean, staticReason?: string): Availability {
  if (key.owned) return { allowed: false, reason: `Brokerium sets ${key.name} from ${key.owned}` };
  if (key.sensitive || key.type === 'password') {
    return { allowed: false, reason: `${key.name} holds a secret, which the configuration does not keep` };
  }
  if (key.readOnly && !staticAllowed) {
    return { allowed: false, reason: `Static keys change in server.properties: ${staticReason ?? 'not on this cluster'}` };
  }
  return { allowed: true };
}

/** How a key changes, in the words of the Configuration tab. */
export function updateModeLabel(mode: UpdateMode | undefined): string {
  switch (mode) {
    case 'read-only':
      return 'static, restarts the nodes';
    case 'per-broker':
      return 'dynamic, per broker';
    case 'cluster-wide':
      return 'dynamic, no restart';
    case undefined:
      return 'unknown';
    default: {
      const exhaustive: never = mode;
      return exhaustive;
    }
  }
}

/** The value a key gets when the configuration sets none, and where it comes from. */
export function defaultOf(key: ConfigurationKey, line: string): { value: string | null; source: string } {
  if (key.brokerium) {
    const source = key.brokerium.source;
    switch (source) {
      case 'reliability':
        return { value: key.brokerium.value, source: 'default of Brokerium for reliability' };
      case 'lab':
        return { value: key.brokerium.value, source: 'value of the lab of Docker clusters' };
      default: {
        const exhaustive: never = source;
        return exhaustive;
      }
    }
  }
  return { value: key.default, source: `default of Kafka ${line}` };
}

/** Names a source of DescribeConfigs, such as DYNAMIC_DEFAULT_BROKER_CONFIG. */
export function sourceLabel(source: string): string {
  switch (source) {
    case 'DYNAMIC_BROKER_CONFIG':
      return 'dynamic for the broker';
    case 'DYNAMIC_DEFAULT_BROKER_CONFIG':
      return 'dynamic for the cluster';
    case 'STATIC_BROKER_CONFIG':
      return 'server.properties';
    case 'DEFAULT_CONFIG':
      return 'default';
    default:
      return source.replace(/_CONFIG$/, '').replaceAll('_', ' ').toLowerCase();
  }
}

/** Sums up what the brokers report for a key: one value, or the values with their brokers. */
export function currentSummary(current: CurrentValue[], brokers: number): string {
  if (current.length === 0) return 'not reported';
  const show = (c: CurrentValue) => `${c.value ?? 'hidden'} (${sourceLabel(c.source)})`;
  if (current.length === 1 && current[0].brokers.length === brokers) return show(current[0]);
  return current.map((c) => `${show(c)} on ${c.brokers.join(', ')}`).join('; ');
}

/** The keys that match a search in their name or documentation; onlySet keeps the keys the form sets. */
export function filterKeys(
  keys: ConfigurationKey[],
  query: string,
  onlySet: boolean,
  form: ConfigurationForm,
): ConfigurationKey[] {
  const q = query.trim().toLowerCase();
  const set = (name: string) =>
    (form.cluster[name] ?? '') !== '' || Object.values(form.brokers).some((values) => (values[name] ?? '') !== '');
  return keys.filter(
    (k) =>
      (!onlySet || set(k.name)) &&
      (!q || k.name.toLowerCase().includes(q) || k.documentation.toLowerCase().includes(q)),
  );
}

/** The problems the server found, by key for the whole cluster and by "key@broker" for one broker. */
export function problemsByField(problems: ConfigurationProblem[]): Record<string, string> {
  const out: Record<string, string> = {};
  for (const p of problems) out[p.broker === undefined ? p.key : `${p.key}@${p.broker}`] = p.message;
  return out;
}

/** The problems in the body of an answer 400 invalid_configuration. */
export function problemsOf(body: unknown): ConfigurationProblem[] {
  if (typeof body !== 'object' || body === null || !('problems' in body) || !Array.isArray(body.problems)) return [];
  return body.problems.filter(
    (p): p is ConfigurationProblem => typeof p === 'object' && p !== null && typeof p.key === 'string' && typeof p.message === 'string',
  );
}

/**
 * dynamic keys change at runtime, static keys and the heap with a restart of the nodes; the limits
 * of the Kafka logs with a restart of the nodes on Kafka 4 only.
 */
export type ChangeKind = 'dynamic' | 'static' | 'heap' | 'logging';

/** A change in the plan of apply-configuration. */
export interface ConfigurationChange {
  key: string;
  broker?: number;
  from: string;
  to: string;
  kind: ChangeKind;
  note?: string;
}

function isChangeKind(v: unknown): v is ChangeKind {
  return v === 'dynamic' || v === 'static' || v === 'heap' || v === 'logging';
}

/** The changes of a plan of apply-configuration, from its details. */
export function planChanges(plan: OperationPlan): ConfigurationChange[] {
  const raw = plan.details?.changes;
  if (!Array.isArray(raw)) return [];
  const out: ConfigurationChange[] = [];
  for (const c of raw) {
    if (typeof c !== 'object' || c === null) continue;
    const { key, broker, from, to, kind, note } = c as Record<string, unknown>;
    if (typeof key !== 'string' || typeof from !== 'string' || typeof to !== 'string' || !isChangeKind(kind)) continue;
    out.push({
      key,
      from,
      to,
      kind,
      ...(typeof broker === 'number' ? { broker } : {}),
      ...(typeof note === 'string' ? { note } : {}),
    });
  }
  return out;
}

/** The nodes a plan of apply-configuration restarts, from its details. */
export function planRestarts(plan: OperationPlan): string[] {
  const raw = plan.details?.restart;
  return Array.isArray(raw) ? raw.filter((n): n is string => typeof n === 'string') : [];
}

export function changeKindLabel(kind: ChangeKind): string {
  switch (kind) {
    case 'dynamic':
      return 'dynamic, no restart';
    case 'static':
      return 'static, rolling restart';
    case 'heap':
      return 'heap, rolling restart';
    case 'logging':
      return 'log limits, restart on Kafka 4';
    default: {
      const exhaustive: never = kind;
      return exhaustive;
    }
  }
}

export function changeKindColor(kind: ChangeKind): string {
  switch (kind) {
    case 'dynamic':
      return 'cyan';
    case 'static':
    case 'heap':
      return 'grape';
    case 'logging':
      return 'teal';
    default: {
      const exhaustive: never = kind;
      return exhaustive;
    }
  }
}

/** The name of a heap in a plan. */
export function changeKeyLabel(key: string): string {
  switch (key) {
    case 'brokerHeap':
      return 'heap of the brokers';
    case 'controllerHeap':
      return 'heap of the controllers';
    case 'logging.maxAgeDays':
      return 'days rolled log files are kept';
    case 'logging.maxFiles':
      return 'rolled files kept of each log';
    default:
      return key;
  }
}
