// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { describe, expect, it } from 'vitest';

import { EMPTY_HOST_PATHS, hostPathsOf } from './hostPaths';

describe('hostPathsOf', () => {
  it('keeps the defaults when no field is set', () => {
    expect(hostPathsOf(EMPTY_HOST_PATHS)).toBeUndefined();
    expect(hostPathsOf({ dataDirs: [' ', ''], metadataDir: ' ', logDir: '', kafkaDir: '' })).toBeUndefined();
  });

  it('sends the fields that are set without the spaces around them', () => {
    expect(
      hostPathsOf({ dataDirs: [' /data/1', '', '/data/2 '], metadataDir: '', logDir: ' /var/log/kafka', kafkaDir: '' }),
    ).toEqual({ dataDirs: ['/data/1', '/data/2'], logDir: '/var/log/kafka' });
    expect(hostPathsOf({ dataDirs: [''], metadataDir: '/meta', logDir: '', kafkaDir: '/srv/kafka' })).toEqual({
      metadataDir: '/meta',
      kafkaDir: '/srv/kafka',
    });
  });
});
