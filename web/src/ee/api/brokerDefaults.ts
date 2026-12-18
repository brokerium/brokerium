// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';

import { api } from '../../api/client';
import { type ConfigPatch, clusterPath } from '../../api/clusters';
import type { ConfigEntry } from '../../api/types';

/** Source of the cluster-wide values. */
export const CLUSTER_DEFAULT_SOURCE = 'DYNAMIC_DEFAULT_BROKER_CONFIG';

export interface BrokerDefaults {
  /** The broker that lists the keys, and the values of keys without a cluster-wide value. */
  broker: number;
  configs: ConfigEntry[];
}

export interface BrokerDefaultsChange extends ConfigPatch {
  /** Stops after Kafka validated the change. */
  dryRun: boolean;
}

export interface KeyChange {
  name: string;
  /** Cluster-wide values before and after the change; null without one, empty for sensitive keys. */
  from: string | null;
  to: string | null;
  sensitive?: boolean;
  /** The broker does not list the key. */
  unknown?: boolean;
}

export interface BrokerDefaultsResult {
  changes: KeyChange[];
  dryRun: boolean;
}

const defaultsPath = (clusterId: string) => clusterPath(clusterId, '/brokers/default/configs');

export const brokerDefaultsKey = (clusterId: string) => ['clusters', clusterId, 'brokers', 'default', 'configs'] as const;

export function useBrokerDefaults(clusterId: string, enabled: boolean) {
  return useQuery({
    queryKey: brokerDefaultsKey(clusterId),
    queryFn: () => api.get<BrokerDefaults>(defaultsPath(clusterId)),
    enabled,
    meta: { silent: true },
  });
}

export function useAlterBrokerDefaults(clusterId: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (change: BrokerDefaultsChange) => api.patch<BrokerDefaultsResult>(defaultsPath(clusterId), change),
    onSuccess: (res) => {
      // Includes the configs of every broker, whose values may come from the cluster-wide ones.
      if (!res.dryRun) void qc.invalidateQueries({ queryKey: ['clusters', clusterId, 'brokers'] });
    },
    meta: { errorTitle: 'Could not change the cluster defaults' },
  });
}
