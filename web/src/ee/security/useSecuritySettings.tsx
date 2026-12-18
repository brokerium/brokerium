// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { useState } from 'react';

import { useFeature } from '../../hooks/useFeature';
import type { NewClusterSettings, UseNewClusterSettings } from '../../lib/edition';
import { uploadSecurity } from '../api/security';
import { SECURITY } from '../features';
import {
  authenticated,
  initialSecurityForm,
  type SecurityForm,
  securityErrors,
  securityParams,
  securityPlanError,
  securityUpload,
} from './listeners';
import { LockedListenersSettings, NewClusterListenersSection } from './NewClusterListenersSection';

const NONE: NewClusterSettings = { section: null, params: {}, planFailed: () => undefined };

/**
 * The listeners, ports, bind addresses, TLS and SASL that a new Docker or agent cluster starts with
 * (ADR 0026), in the forms that create clusters.
 */
export const useSecuritySettings: UseNewClusterSettings = ({ provider, hosts = [] }) => {
  const { feature, availability } = useFeature(SECURITY);
  const [form, setForm] = useState<SecurityForm>(() => initialSecurityForm(provider));
  const [refused, setRefused] = useState<string>();
  if (!feature) return NONE;
  if (!availability.allowed) return { ...NONE, section: <LockedListenersSettings reason={availability.reason} /> };

  const errors = securityErrors(form, provider, hosts);
  const upload = securityUpload(form, hosts);
  return {
    section: (
      <NewClusterListenersSection
        provider={provider}
        hosts={hosts}
        form={form}
        errors={errors}
        refused={refused}
        onChange={(change) => {
          setForm(change);
          setRefused(undefined);
        }}
      />
    ),
    params: securityParams(form, hosts),
    error: Object.keys(errors).length > 0 ? 'Correct the listeners and security marked in red first' : undefined,
    planFailed: (err) => setRefused(securityPlanError(err)),
    prepare: upload
      ? async (clusterId) => {
          await uploadSecurity(clusterId, upload);
        }
      : undefined,
    authenticates: form.custom && authenticated(form.listeners),
  };
};
