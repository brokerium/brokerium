// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { useMemo } from 'react';

import { useFeature } from '../../hooks/useFeature';
import type { ConfigKeyInfo, ConfigScope, UseConfigCatalog } from '../../lib/edition';
import { type CatalogKey, type ConfigurationCatalog, useConfigurationCatalog } from '../api/configuration';
import { CONFIGURATION } from '../features';

function keysOf(catalog: ConfigurationCatalog, scope: ConfigScope): CatalogKey[] {
  switch (scope) {
    case 'broker':
      return catalog.broker;
    case 'topic':
      return catalog.topic;
    default: {
      const exhaustive: never = scope;
      return exhaustive;
    }
  }
}

/** The catalog of the release of a cluster for the configuration tables of brokers and topics. */
export const useConfigCatalog: UseConfigCatalog = (clusterId, scope) => {
  const { availability } = useFeature(CONFIGURATION);
  const { data } = useConfigurationCatalog(clusterId, availability.allowed);
  return useMemo(() => {
    if (!data) return undefined;
    return new Map<string, ConfigKeyInfo>(
      keysOf(data, scope).map((k) => [k.name, { default: k.default, documentation: k.documentation, readOnly: k.readOnly }]),
    );
  }, [data, scope]);
};
