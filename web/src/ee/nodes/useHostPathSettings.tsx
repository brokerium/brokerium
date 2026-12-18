// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { useState } from 'react';

import { isApiError } from '../../api/errors';
import { useFeature } from '../../hooks/useFeature';
import type { HostPathSettings, UseHostPathSettings } from '../../lib/edition';
import { CONFIGURATION } from '../features';
import { EMPTY_HOST_PATHS, type HostPathsForm, hostPathsOf } from './hostPaths';
import { HostPathsSection, LockedHostPaths } from './HostPathsSection';

const NONE: HostPathSettings = { section: null, requestFailed: () => undefined };

/** The Kafka directories of a new host in the Add host dialog, which the server checks like the install script. */
export const useHostPathSettings: UseHostPathSettings = () => {
  const { feature, availability } = useFeature(CONFIGURATION);
  const [form, setForm] = useState<HostPathsForm>(EMPTY_HOST_PATHS);
  const [error, setError] = useState<string>();
  if (!feature) return NONE;
  if (!availability.allowed) return { ...NONE, section: <LockedHostPaths reason={availability.reason} /> };
  return {
    section: (
      <HostPathsSection
        form={form}
        error={error}
        onChange={(f) => {
          setForm(f);
          setError(undefined);
        }}
      />
    ),
    paths: hostPathsOf(form),
    requestFailed: (err) => setError(isApiError(err) && err.code === 'invalid_paths' ? err.message : undefined),
  };
};
