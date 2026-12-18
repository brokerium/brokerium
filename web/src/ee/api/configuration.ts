// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { keepPreviousData, useMutation, useQuery, useQueryClient } from '@tanstack/react-query';

import { api } from '../../api/client';
import { clusterPath } from '../../api/clusters';
import { operationKeys } from '../../api/operations';
import type { Operation, OperationPlan } from '../../api/types';

/** read-only keys change in server.properties; the others at runtime, for a broker or the cluster. */
export type UpdateMode = 'read-only' | 'per-broker' | 'cluster-wide';

/** A key of the catalog of a Kafka release (ADR 0025). */
export interface CatalogKey {
  name: string;
  /** boolean, string, int, short, long, double, list, class or password. */
  type: string;
  /** The default of the release; null for keys without one. */
  default: string | null;
  documentation: string;
  importance?: 'high' | 'medium' | 'low';
  sensitive: boolean;
  readOnly: boolean;
  /** Broker keys only. */
  updateMode?: UpdateMode;
}

/** The Kafka release of a cluster and the catalog that describes it. */
export interface KafkaRelease {
  version: string;
  /** The minor release of the catalog. */
  line: string;
  generated: string;
  exact: boolean;
  note?: string;
}

/** Rolled files of every Kafka log are kept maxAgeDays days, at most maxFiles of each log. */
export interface LogLimits {
  maxAgeDays: number;
  maxFiles: number;
}

export interface DesiredConfiguration {
  /** Values of broker keys for the whole cluster. */
  cluster: Record<string, string>;
  /** Values of dynamic keys for single brokers, by node id. */
  brokers: Record<string, Record<string, string>>;
  /** Heap options such as "-Xms1g -Xmx1g"; empty for the default. */
  brokerHeap: string;
  controllerHeap: string;
  /** Limits of the Kafka application logs; null for the defaults. */
  logging: LogLimits | null;
}

/** reliability: values every cluster Brokerium creates keeps; lab: values of Docker clusters. */
export type BrokeriumDefaultSource = 'reliability' | 'lab';

export interface CurrentValue {
  /** Null for secrets. */
  value: string | null;
  source: string;
  brokers: number[];
}

export interface ConfigurationKey extends CatalogKey {
  section?: string;
  /** What Brokerium derives the key from; the configuration cannot set it. */
  owned?: string;
  /** A configured key that the catalog of the release does not list. */
  unknown?: boolean;
  /** The value Brokerium renders when the configuration sets none. */
  brokerium?: { value: string; source: BrokeriumDefaultSource };
  desired?: string;
  brokerValues?: Record<string, string>;
  current: CurrentValue[];
}

export interface ConfigurationSection {
  id: string;
  title: string;
  keys: string[];
}

export interface ConfigurationPath {
  nodeId: number;
  node?: string;
  role?: string;
  /** The Kafka data directory the agent of the node reports. */
  dataDir?: string;
  logDirs?: string;
  metadataLogDir?: string;
  /** The limits of the Kafka logs that the agent applies; absent when Kafka keeps the logging of its release. */
  logging?: LogLimits;
}

export interface ConfigurationListeners {
  broker: number;
  listeners: string;
  advertisedListeners: string;
  protocolMap: string;
  interBrokerListener: string;
  controllerListeners: string;
}

/** The heaps of brokers and controllers when the configuration sets none. */
export interface DefaultHeaps {
  broker: string;
  controller: string;
  /** lab: the heaps of the lab that Docker clusters keep; else those of kafka-server-start.sh. */
  source?: 'lab';
}

/** GET /clusters/{id}/configuration */
export interface ConfigurationView {
  release: KafkaRelease;
  /** Whether static keys and the heap can change, and why not. */
  static: { allowed: boolean; reason?: string };
  desired: DesiredConfiguration;
  /** 0 before the first change. */
  revision: number;
  updatedBy?: string;
  updatedAt?: string;
  defaultHeaps: DefaultHeaps;
  defaultLogging: LogLimits;
  sections: ConfigurationSection[];
  keys: ConfigurationKey[];
  brokers: { id: number; host: string; alive: boolean }[];
  paths: ConfigurationPath[];
  listeners: ConfigurationListeners[];
}

/** A value that cannot be applied; the heaps have the keys brokerHeap and controllerHeap. */
export interface ConfigurationProblem {
  key: string;
  broker?: number;
  message: string;
}

export interface SaveConfigurationRequest extends DesiredConfiguration {
  /** The revision the configuration was loaded with. */
  revision: number;
  dryRun?: boolean;
}

/** Answer of PUT /clusters/{id}/configuration: the plan of apply-configuration. */
export interface ConfigurationPlan {
  dryRun: boolean;
  plan: OperationPlan;
  steps: { name: string; kind: string }[];
  /** The planned operation, unless the request was a dry run. */
  operation?: Operation;
}

export interface ConfigurationCatalog {
  release: KafkaRelease;
  broker: CatalogKey[];
  topic: CatalogKey[];
}

/** GET /configuration/new-cluster: the keys and defaults of a cluster that Brokerium creates. */
export interface NewClusterConfiguration {
  release: KafkaRelease;
  defaultHeaps: DefaultHeaps;
  sections: ConfigurationSection[];
  /** Every broker key of the catalog, without values of brokers. */
  keys: ConfigurationKey[];
}

export type NewClusterProvider = 'docker' | 'agent';

export const configurationKeys = {
  view: (clusterId: string) => ['clusters', clusterId, 'configuration'] as const,
  catalog: (clusterId: string) => ['clusters', clusterId, 'configuration', 'catalog'] as const,
  newCluster: (provider: NewClusterProvider, version: string, brokers: number) =>
    ['configuration', 'new-cluster', provider, version, brokers] as const,
};

const path = (clusterId: string, suffix = '') => clusterPath(clusterId, `/configuration${suffix}`);

export function useConfiguration(clusterId: string) {
  return useQuery({
    queryKey: configurationKeys.view(clusterId),
    queryFn: () => api.get<ConfigurationView>(path(clusterId)),
    meta: { silent: true },
  });
}

/** Reads the configuration of the brokers again. */
export function useRefreshConfiguration(clusterId: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: () => api.get<ConfigurationView>(path(clusterId, '?fresh=1')),
    onSuccess: (view) => qc.setQueryData(configurationKeys.view(clusterId), view),
    meta: { errorTitle: 'Could not read the configuration' },
  });
}

export function useConfigurationCatalog(clusterId: string, enabled: boolean) {
  return useQuery({
    queryKey: configurationKeys.catalog(clusterId),
    queryFn: () => api.get<ConfigurationCatalog>(path(clusterId, '/catalog')),
    enabled,
    staleTime: Infinity,
    retry: false,
    meta: { silent: true },
  });
}

/**
 * The keys and defaults of a new cluster of a provider with a Kafka version and this many brokers
 * and combined nodes; 0 brokers stands for the defaults of three or more.
 */
export function useNewClusterConfiguration(provider: NewClusterProvider, version: string | null, brokers: number, enabled: boolean) {
  const query = new URLSearchParams({ version: version ?? '', provider });
  if (brokers > 0) query.set('brokers', String(brokers));
  return useQuery({
    queryKey: configurationKeys.newCluster(provider, version ?? '', brokers),
    queryFn: () => api.get<NewClusterConfiguration>(`/configuration/new-cluster?${query}`),
    enabled: enabled && version !== null,
    staleTime: Infinity,
    placeholderData: keepPreviousData,
    retry: false,
    meta: { silent: true },
  });
}

/** Plans the configuration as apply-configuration; the tab shows the problems of refused values. */
export function useSaveConfiguration(clusterId: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (req: SaveConfigurationRequest) => api.put<ConfigurationPlan>(path(clusterId), req),
    onSuccess: (res) => {
      if (!res.operation) return;
      qc.setQueryData(operationKeys.detail(res.operation.id), res.operation);
      void qc.invalidateQueries({ queryKey: operationKeys.cluster(clusterId) });
    },
    meta: { silent: true },
  });
}
