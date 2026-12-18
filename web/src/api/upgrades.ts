// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

import { useQuery } from '@tanstack/react-query';

import { api } from './client';
import { clusterPath } from './clusters';
import type { UpgradeReport } from './types';

export const upgradeKeys = {
  targets: (clusterId: string) => ['upgrade-targets', clusterId] as const,
};

/** The Kafka releases that a cluster can be upgraded to, with the releases its nodes run. */
export function useUpgradeTargets(clusterId: string, enabled = true) {
  return useQuery({
    queryKey: upgradeKeys.targets(clusterId),
    queryFn: () => api.get<UpgradeReport>(clusterPath(clusterId, '/upgrade-targets')),
    enabled,
    refetchInterval: 30_000,
  });
}
