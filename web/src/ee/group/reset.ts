// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import type { ResetRequest, ResetResult, ResetStrategy } from '../api/groupTools';

export const STRATEGIES: { value: ResetStrategy; label: string }[] = [
  { value: 'earliest', label: 'Earliest offset' },
  { value: 'latest', label: 'Latest offset' },
  { value: 'timestamp', label: 'Time' },
  { value: 'duration', label: 'Duration back' },
  { value: 'shift', label: 'Shift by records' },
  { value: 'offset', label: 'Offset of one partition' },
];

export type DurationUnit = 'minutes' | 'hours' | 'days';

export const DURATION_UNITS: { value: DurationUnit; label: string }[] = [
  { value: 'minutes', label: 'minutes' },
  { value: 'hours', label: 'hours' },
  { value: 'days', label: 'days' },
];

export interface ResetForm {
  /** Every topic with committed offsets instead of the chosen topics. */
  allTopics: boolean;
  topics: string[];
  strategy: ResetStrategy;
  /** Local time in the format of a datetime-local input, for timestamp. */
  time: string;
  durationAmount: number | '';
  durationUnit: DurationUnit;
  shiftRecords: number | '';
  shiftBack: boolean;
  /** The partition and offset of offset. */
  partition: number | null;
  offset: number | '';
}

export const EMPTY_FORM: ResetForm = {
  allTopics: false,
  topics: [],
  strategy: 'earliest',
  time: '',
  durationAmount: 1,
  durationUnit: 'hours',
  shiftRecords: '',
  shiftBack: true,
  partition: null,
  offset: '',
};

/** An amount of minutes, hours or days in the syntax of Go durations, which has no days. */
export function goDuration(amount: number, unit: DurationUnit): string {
  switch (unit) {
    case 'minutes':
      return `${amount}m`;
    case 'hours':
      return `${amount}h`;
    case 'days':
      return `${amount * 24}h`;
    default: {
      const exhaustive: never = unit;
      return exhaustive;
    }
  }
}

/** Builds the request of a form; null while the form is incomplete. */
export function resetRequest(form: ResetForm, dryRun: boolean): ResetRequest | null {
  const scope: Pick<ResetRequest, 'topics' | 'allTopics'> | null = form.allTopics
    ? { allTopics: true }
    : form.topics.length > 0
      ? { topics: form.topics.map((topic) => ({ topic })) }
      : null;
  if (scope === null) return null;
  switch (form.strategy) {
    case 'earliest':
    case 'latest':
      return { ...scope, to: form.strategy, dryRun };
    case 'timestamp': {
      const ms = form.time ? new Date(form.time).getTime() : Number.NaN;
      return Number.isFinite(ms) ? { ...scope, to: 'timestamp', timestamp: ms, dryRun } : null;
    }
    case 'duration':
      return form.durationAmount !== '' && form.durationAmount > 0
        ? { ...scope, to: 'duration', duration: goDuration(form.durationAmount, form.durationUnit), dryRun }
        : null;
    case 'shift':
      return form.shiftRecords !== '' && form.shiftRecords > 0
        ? { ...scope, to: 'shift', shift: form.shiftBack ? -form.shiftRecords : form.shiftRecords, dryRun }
        : null;
    case 'offset':
      if (form.allTopics || form.topics.length !== 1 || form.partition === null || form.offset === '') return null;
      return { topics: [{ topic: form.topics[0], partitions: [form.partition] }], to: 'offset', offset: form.offset, dryRun };
    default: {
      const exhaustive: never = form.strategy;
      return exhaustive;
    }
  }
}

/** How many more records the group has to read after the reset; negative when it skips records. */
export function lagDelta(result: Pick<ResetResult, 'lagBefore' | 'lagAfter'>): number {
  return result.lagAfter - result.lagBefore;
}
