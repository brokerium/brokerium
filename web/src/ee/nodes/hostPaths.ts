// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import type { HostPaths } from '../../api/types';

/** The Kafka directory fields of the Add host dialog as they are typed. */
export interface HostPathsForm {
  dataDirs: string[];
  metadataDir: string;
  logDir: string;
  kafkaDir: string;
}

export const EMPTY_HOST_PATHS: HostPathsForm = { dataDirs: [''], metadataDir: '', logDir: '', kafkaDir: '' };

/** What the install script uses for the directories that the dialog leaves empty. */
export const HOST_PATH_DEFAULTS = {
  dataDir: '/var/lib/kafka/data',
  logDir: '/var/lib/brokerium-agent/logs',
  kafkaDir: '/opt/brokerium/kafka',
} as const;

/**
 * The directories of the join token: the fields that are set, without the spaces around them;
 * undefined when none is, which keeps the defaults of the install script.
 */
export function hostPathsOf(form: HostPathsForm): HostPaths | undefined {
  const paths: HostPaths = {};
  const dataDirs = form.dataDirs.map((d) => d.trim()).filter((d) => d !== '');
  if (dataDirs.length > 0) paths.dataDirs = dataDirs;
  for (const key of ['metadataDir', 'logDir', 'kafkaDir'] as const) {
    const dir = form[key].trim();
    if (dir !== '') paths[key] = dir;
  }
  return Object.keys(paths).length > 0 ? paths : undefined;
}
