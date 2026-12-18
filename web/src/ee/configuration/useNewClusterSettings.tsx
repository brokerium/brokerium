// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { useMemo, useState } from 'react';

import { isApiError } from '../../api/errors';
import { useFeature } from '../../hooks/useFeature';
import type { NewClusterSettings, UseNewClusterSettings } from '../../lib/edition';
import { useNewClusterConfiguration } from '../api/configuration';
import { CONFIGURATION } from '../features';
import { type ConfigurationForm, formFromDesired, problemsByField, problemsOf, without } from './configuration';
import { KAFKA_CLUSTER_ID, newClusterErrors, newClusterParams, unknownKeys } from './newCluster';
import { LockedNewClusterSettings, NewClusterSection } from './NewClusterSection';

const EMPTY_FORM: ConfigurationForm = formFromDesired({ cluster: {}, brokers: {}, brokerHeap: '', controllerHeap: '', logging: null });

const NONE: NewClusterSettings = { section: null, params: {}, planFailed: () => undefined };

/**
 * The Kafka configuration and the cluster id that a new Docker or agent cluster starts with
 * (ADR 0025), in the forms that create clusters.
 */
export const useConfigurationSettings: UseNewClusterSettings = ({ provider, version, brokers }) => {
  const { feature, availability } = useFeature(CONFIGURATION);
  const [form, setForm] = useState<ConfigurationForm>(EMPTY_FORM);
  const [clusterId, setClusterId] = useState('');
  const [problems, setProblems] = useState<Record<string, string>>({});
  const template = useNewClusterConfiguration(provider, version, brokers, availability.allowed);
  const catalog = useMemo(
    () => (template.data ? { keys: new Map(template.data.keys.map((k) => [k.name, k])), line: template.data.release.line } : undefined),
    [template.data],
  );
  if (!feature) return NONE;
  if (!availability.allowed) return { ...NONE, section: <LockedNewClusterSettings reason={availability.reason} /> };

  const clientErrors = newClusterErrors(form, clusterId, catalog);
  const keys = template.data && catalog ? [...template.data.keys, ...unknownKeys(form, catalog.keys)] : [];
  return {
    section: (
      <NewClusterSection
        provider={provider}
        version={version}
        template={template.data}
        loading={template.isFetching}
        error={template.error}
        keys={keys}
        form={form}
        clusterId={clusterId}
        errors={{ ...problems, ...clientErrors }}
        onValue={(name, value) => {
          setForm((f) => ({ ...f, cluster: { ...f.cluster, [name]: value } }));
          setProblems((p) => without(p, name));
        }}
        onHeap={(field, heap) => {
          setForm((f) => ({ ...f, [field]: heap }));
          setProblems((p) => without(p, field));
        }}
        onClusterId={(id) => {
          setClusterId(id);
          setProblems((p) => without(p, KAFKA_CLUSTER_ID));
        }}
      />
    ),
    params: newClusterParams(form, clusterId),
    error: Object.keys(clientErrors).length > 0 ? 'Correct the values marked in red first' : undefined,
    planFailed: (err) => setProblems(isApiError(err) ? problemsByField(problemsOf(err.body)) : {}),
  };
};
