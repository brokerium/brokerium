// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import type { OperationPlan, StartConfiguration } from '../../api/types';
import type { NewClusterParams } from '../../lib/edition';
import type { ConfigurationKey } from '../api/configuration';
import { type ConfigurationForm, desiredFromForm, formErrors } from './configuration';

/** The key of the problems of the cluster id, as the server names it. */
export const KAFKA_CLUSTER_ID = 'kafkaClusterId';

const KAFKA_ID = /^[A-Za-z0-9_-]{22}$/;
const ZERO_ID = 'AAAAAAAAAAAAAAAAAAAAAA';
const METADATA_TOPIC_ID = 'AAAAAAAAAAAAAAAAAAAAAQ';

/** Why Kafka would not take a cluster id, as the server checks it; undefined for a valid or an empty id. */
export function kafkaClusterIdError(raw: string): string | undefined {
  const id = raw.trim();
  if (id === '') return undefined;
  if (!KAFKA_ID.test(id)) return '22 characters of A-Z, a-z, 0-9, - and _, as kafka-storage random-uuid prints them';
  // 22 characters hold 132 bits for the 128 of the id: the last one carries two bits and zeros.
  if (!'AQgw'.includes(id.charAt(21))) return 'The last character of a cluster id is A, Q, g or w';
  if (id === ZERO_ID) return 'Kafka reserves the zero id';
  if (id === METADATA_TOPIC_ID) return 'Kafka reserves this id for its metadata topic';
  return undefined;
}

/** A random cluster id like those of kafka-storage random-uuid, which never start with -. */
export function randomKafkaClusterId(): string {
  for (;;) {
    const bytes = crypto.getRandomValues(new Uint8Array(16));
    const id = btoa(String.fromCharCode(...bytes))
      .replaceAll('+', '-')
      .replaceAll('/', '_')
      .replace(/=+$/, '');
    if (!id.startsWith('-') && kafkaClusterIdError(id) === undefined) return id;
  }
}

/** The configured keys that the catalog does not list, for example after choosing another release. */
export function unknownKeys(form: ConfigurationForm, keys: ReadonlyMap<string, ConfigurationKey>): ConfigurationKey[] {
  return Object.entries(form.cluster)
    .filter(([name, value]) => value.trim() !== '' && !keys.has(name))
    .map(([name]) => ({
      name,
      type: 'string',
      default: null,
      documentation: '',
      sensitive: false,
      readOnly: false,
      unknown: true,
      current: [],
    }));
}

/**
 * The messages of the values and the cluster id of a new cluster that the server would refuse;
 * without the catalog of the release, only those of the heaps and the cluster id.
 */
export function newClusterErrors(
  form: ConfigurationForm,
  clusterId: string,
  catalog: { keys: ReadonlyMap<string, ConfigurationKey>; line: string } | undefined,
): Record<string, string> {
  const out = formErrors(form, catalog?.keys ?? new Map());
  if (catalog) {
    for (const k of unknownKeys(form, catalog.keys)) out[k.name] = `Not a broker key of Kafka ${catalog.line}; clear it`;
  }
  const idError = kafkaClusterIdError(clusterId);
  if (idError) out[KAFKA_CLUSTER_ID] = idError;
  return out;
}

/** The parameters of bootstrap-cluster for the form: only what it sets. */
export function newClusterParams(form: ConfigurationForm, clusterId: string): NewClusterParams {
  const { cluster, brokers, brokerHeap, controllerHeap } = desiredFromForm(form);
  const configuration: StartConfiguration = {
    ...(Object.keys(cluster).length > 0 ? { cluster } : {}),
    ...(Object.keys(brokers).length > 0 ? { brokers } : {}),
    ...(brokerHeap ? { brokerHeap } : {}),
    ...(controllerHeap ? { controllerHeap } : {}),
  };
  const id = clusterId.trim();
  return {
    ...(Object.keys(configuration).length > 0 ? { configuration } : {}),
    ...(id ? { kafkaClusterId: id } : {}),
  };
}

/** How many of these keys the form sets, and how many of them have errors. */
export function sectionState(
  names: readonly string[],
  form: ConfigurationForm,
  errors: Record<string, string>,
): { set: number; invalid: number } {
  return {
    set: names.filter((n) => (form.cluster[n] ?? '').trim() !== '').length,
    invalid: names.filter((n) => errors[n] !== undefined).length,
  };
}

function isValues(v: unknown): v is Record<string, string> {
  return typeof v === 'object' && v !== null && Object.values(v).every((x) => typeof x === 'string');
}

/** The configuration that a plan of bootstrap-cluster starts the nodes with, from its details. */
export function planStartConfiguration(plan: OperationPlan): StartConfiguration | undefined {
  const raw = plan.details?.configuration;
  if (typeof raw !== 'object' || raw === null) return undefined;
  const { cluster, brokers, brokerHeap, controllerHeap } = raw as Record<string, unknown>;
  const out: StartConfiguration = {};
  if (isValues(cluster)) out.cluster = cluster;
  if (typeof brokers === 'object' && brokers !== null) {
    out.brokers = Object.fromEntries(Object.entries(brokers).filter((e): e is [string, Record<string, string>] => isValues(e[1])));
  }
  if (typeof brokerHeap === 'string') out.brokerHeap = brokerHeap;
  if (typeof controllerHeap === 'string') out.controllerHeap = controllerHeap;
  return out;
}

/** The id that a plan of bootstrap-cluster formats the storage with. */
export function planKafkaClusterId(plan: OperationPlan): string | undefined {
  const id = plan.details?.kafkaClusterId;
  return typeof id === 'string' ? id : undefined;
}

/** A value of the configuration of a new cluster: a key or a heap, for the cluster or one broker. */
export interface StartValue {
  key: string;
  /** "cluster", or "broker <id>". */
  scope: string;
  value: string;
}

/** The values of a configuration that a new cluster starts with, keys sorted, heaps last. */
export function startValues(cfg: StartConfiguration): StartValue[] {
  const byKey = (a: [string, string], b: [string, string]) => a[0].localeCompare(b[0]);
  const out: StartValue[] = Object.entries(cfg.cluster ?? {})
    .sort(byKey)
    .map(([key, value]) => ({ key, scope: 'cluster', value }));
  for (const [broker, values] of Object.entries(cfg.brokers ?? {}).sort((a, b) => Number(a[0]) - Number(b[0]))) {
    for (const [key, value] of Object.entries(values).sort(byKey)) out.push({ key, scope: `broker ${broker}`, value });
  }
  if (cfg.brokerHeap) out.push({ key: 'brokerHeap', scope: 'cluster', value: cfg.brokerHeap });
  if (cfg.controllerHeap) out.push({ key: 'controllerHeap', scope: 'cluster', value: cfg.controllerHeap });
  return out;
}
