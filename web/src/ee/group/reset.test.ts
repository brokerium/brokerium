// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { describe, expect, it } from 'vitest';

import { EMPTY_FORM, goDuration, lagDelta, type ResetForm, resetRequest } from './reset';

const form = (patch: Partial<ResetForm>): ResetForm => ({ ...EMPTY_FORM, topics: ['orders', 'payments'], ...patch });

describe('goDuration', () => {
  it('writes minutes and hours, and days as hours', () => {
    expect(goDuration(90, 'minutes')).toBe('90m');
    expect(goDuration(1, 'hours')).toBe('1h');
    expect(goDuration(2, 'days')).toBe('48h');
  });
});

describe('resetRequest', () => {
  it('needs topics or all topics', () => {
    expect(resetRequest(form({ topics: [] }), true)).toBeNull();
    expect(resetRequest(form({ topics: [], allTopics: true, strategy: 'latest' }), false)).toEqual({
      allTopics: true,
      to: 'latest',
      dryRun: false,
    });
  });

  it('resets every partition of the chosen topics', () => {
    expect(resetRequest(form({}), true)).toEqual({
      topics: [{ topic: 'orders' }, { topic: 'payments' }],
      to: 'earliest',
      dryRun: true,
    });
  });

  it('shifts back with a negative number of records', () => {
    expect(resetRequest(form({ strategy: 'shift', shiftRecords: 100 }), true)?.shift).toBe(-100);
    expect(resetRequest(form({ strategy: 'shift', shiftRecords: 5, shiftBack: false }), true)?.shift).toBe(5);
    expect(resetRequest(form({ strategy: 'shift', shiftRecords: '' }), true)).toBeNull();
    expect(resetRequest(form({ strategy: 'shift', shiftRecords: 0 }), true)).toBeNull();
  });

  it('goes back a duration', () => {
    expect(resetRequest(form({ strategy: 'duration', durationAmount: 3, durationUnit: 'days' }), true)?.duration).toBe('72h');
    expect(resetRequest(form({ strategy: 'duration', durationAmount: '' }), true)).toBeNull();
  });

  it('reads the time in local time', () => {
    const local = '2026-12-18T10:30:00';
    expect(resetRequest(form({ strategy: 'timestamp', time: local }), true)?.timestamp).toBe(new Date(local).getTime());
    expect(resetRequest(form({ strategy: 'timestamp', time: '' }), true)).toBeNull();
  });

  it('sets an offset in one partition only', () => {
    const offset = { strategy: 'offset' as const, partition: 3, offset: 1200 };
    expect(resetRequest(form(offset), true)).toBeNull();
    expect(resetRequest(form({ ...offset, topics: ['orders'] }), true)).toEqual({
      topics: [{ topic: 'orders', partitions: [3] }],
      to: 'offset',
      offset: 1200,
      dryRun: true,
    });
    expect(resetRequest(form({ ...offset, topics: ['orders'], partition: null }), true)).toBeNull();
    expect(resetRequest(form({ ...offset, topics: [], allTopics: true }), true)).toBeNull();
  });
});

describe('lagDelta', () => {
  it('is positive when the group reads records again', () => {
    expect(lagDelta({ lagBefore: 10, lagAfter: 70 })).toBe(60);
    expect(lagDelta({ lagBefore: 70, lagAfter: 0 })).toBe(-70);
  });
});
