// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { Fragment } from 'react';

import type { NewClusterSettings, UseNewClusterSettings } from '../lib/edition';
import { useConfigurationSettings } from './configuration/useNewClusterSettings';
import { useSecuritySettings } from './security/useSecuritySettings';

/** The settings of every Enterprise feature as one: sections in order, their parameters together. */
export function combineNewClusterSettings(all: NewClusterSettings[]): NewClusterSettings {
  const prepares = all.flatMap((s) => (s.prepare ? [s.prepare] : []));
  return {
    section: all.some((s) => s.section) ? all.map((s, i) => <Fragment key={i}>{s.section}</Fragment>) : null,
    params: Object.assign({}, ...all.map((s) => s.params)),
    error: all.find((s) => s.error)?.error,
    planFailed: (error) => all.forEach((s) => s.planFailed(error)),
    prepare:
      prepares.length > 0
        ? async (clusterId) => {
            for (const prepare of prepares) await prepare(clusterId);
          }
        : undefined,
    authenticates: all.some((s) => s.authenticates),
  };
}

/** The Kafka configuration, the cluster id and the listeners and security of a new cluster. */
export const useNewClusterSettings: UseNewClusterSettings = (cluster) =>
  combineNewClusterSettings([useConfigurationSettings(cluster), useSecuritySettings(cluster)]);
