// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { useQuery } from '@tanstack/react-query';

import { api } from '../../api/client';
import { clusterPath } from '../../api/clusters';

/** patch: the latest release of the line that the cluster runs; line: a release of a later line. */
export type HintKind = 'patch' | 'line';

/** A release to upgrade a cluster to next, with the reasons. */
export interface UpgradeHint {
  kind: HintKind;
  version: string;
  /** The reasons, the main one first. */
  why: string[];
  /** The cluster cannot be upgraded to the release yet; todo says what to do first. */
  blocked: boolean;
  todo: string[];
  /** Known defects of the release and Java runtimes its line does not support. */
  warnings: string[];
}

/** GET /clusters/{id}/upgrade-hints: the hints in the order to follow them. */
export interface UpgradeHints {
  hints: UpgradeHint[];
  /** Why there are no hints. */
  note?: string;
}

/** The upgrade hints of a cluster; enabled only while the license covers them. */
export function useUpgradeHints(clusterId: string, enabled: boolean) {
  return useQuery({
    queryKey: ['upgrade-hints', clusterId],
    queryFn: () => api.get<UpgradeHints>(clusterPath(clusterId, '/upgrade-hints')),
    enabled,
    refetchInterval: 30_000,
  });
}
