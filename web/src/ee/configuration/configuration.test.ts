// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { describe, expect, it } from 'vitest';

import type { ConfigurationKey, DesiredConfiguration } from '../api/configuration';
import {
  changedKeys,
  currentSummary,
  defaultOf,
  desiredFromForm,
  filterKeys,
  formatHeap,
  formFromDesired,
  heapError,
  keyAvailability,
  parseHeap,
  planChanges,
  planRestarts,
  problemsByField,
  problemsOf,
  sameDesired,
  sameHeap,
  sentence,
  updateModeLabel,
  valueError,
} from './configuration';

function key(overrides: Partial<ConfigurationKey>): ConfigurationKey {
  return {
    name: 'num.io.threads',
    type: 'int',
    default: '8',
    documentation: 'The number of threads that the server uses for processing requests.',
    sensitive: false,
    readOnly: false,
    updateMode: 'cluster-wide',
    current: [],
    ...overrides,
  };
}

const empty: DesiredConfiguration = { cluster: {}, brokers: {}, brokerHeap: '', controllerHeap: '' };

describe('heap', () => {
  it('reads and writes heap options', () => {
    expect(parseHeap('-Xmx2g -Xms1g')).toEqual({ xms: '1g', xmx: '2g' });
    expect(parseHeap('')).toEqual({ xms: '', xmx: '' });
    expect(formatHeap({ xms: ' 1g', xmx: '2g ' })).toBe('-Xms1g -Xmx2g');
    expect(formatHeap({ xms: '', xmx: '' })).toBe('');
  });

  it('compares heaps by their sizes', () => {
    expect(sameHeap('-Xmx512m -Xms512m', '-Xms512m -Xmx512m')).toBe(true);
    expect(sameHeap('-Xms512m -Xmx512m', '-Xms512m -Xmx1g')).toBe(false);
    expect(sameHeap('', '-Xms1g -Xmx1g')).toBe(false);
  });

  it('checks heap sizes like the server', () => {
    expect(heapError({ xms: '', xmx: '' })).toBeUndefined();
    expect(heapError({ xms: '512m', xmx: '1g' })).toBeUndefined();
    expect(heapError({ xms: '1g', xmx: '' })).toMatch(/both/);
    expect(heapError({ xms: '1gb', xmx: '1g' })).toMatch(/numbers with k, m or g/);
    expect(heapError({ xms: '2g', xmx: '1g' })).toMatch(/larger than the maximum/);
    expect(heapError({ xms: '128m', xmx: '128m' })).toMatch(/at least 256m/);
  });
});

describe('form', () => {
  const desired: DesiredConfiguration = {
    cluster: { 'num.partitions': '3' },
    brokers: { '101': { 'num.io.threads': '16' } },
    brokerHeap: '-Xms1g -Xmx1g',
    controllerHeap: '',
  };

  it('turns a configuration into a form and back', () => {
    const form = formFromDesired(desired);
    expect(form.brokerHeap).toEqual({ xms: '1g', xmx: '1g' });
    expect(desiredFromForm(form)).toEqual(desired);
  });

  it('trims values and drops empty ones', () => {
    const form = formFromDesired(desired);
    form.cluster['num.partitions'] = ' 6 ';
    form.cluster['log.retention.ms'] = '';
    form.brokers['101']['num.io.threads'] = '';
    expect(desiredFromForm(form)).toEqual({ ...desired, cluster: { 'num.partitions': '6' }, brokers: {} });
  });

  it('compares configurations and names the changed keys', () => {
    expect(sameDesired(desired, desiredFromForm(formFromDesired(desired)))).toBe(true);
    expect(sameDesired(desired, empty)).toBe(false);
    expect(changedKeys(desired, empty)).toEqual(['heap of the brokers', 'num.io.threads (broker 101)', 'num.partitions']);
    expect(changedKeys(desired, desired)).toEqual([]);
    const loaded = { ...desired, brokerHeap: '-Xmx1g -Xms1g' };
    expect(changedKeys(loaded, desiredFromForm(formFromDesired(loaded)))).toEqual([]);
  });
});

describe('valueError', () => {
  it.each([
    ['int', '16', undefined],
    ['int', '-1', undefined],
    ['int', '2147483648', 'A whole number from -2147483648 to 2147483647'],
    ['int', 'many', 'A whole number'],
    ['short', '40000', 'A whole number from -32768 to 32767'],
    ['long', '9223372036854775807', undefined],
    ['long', '9223372036854775808', 'A whole number from -9223372036854775808 to 9223372036854775807'],
    ['boolean', 'TRUE', undefined],
    ['boolean', 'yes', 'true or false'],
    ['double', '0.5', undefined],
    ['double', 'half', 'A number such as 0.5'],
    ['list', 'delete,compact', undefined],
    ['list', 'delete,,compact', 'The list has an empty item'],
    ['class', 'org.example.Policy', undefined],
    ['class', 'not a class', 'The name of a Java class such as org.example.Policy'],
    ['string', 'zstd', undefined],
    ['string', 'a\\b', 'server.properties reads \\ as an escape, so values cannot contain it'],
    ['string', '', undefined],
  ])('%s %j', (type, value, want) => {
    expect(valueError({ type }, value)).toBe(want);
  });
});

describe('keys', () => {
  it('refuses keys Brokerium owns, secrets and static keys without agents', () => {
    expect(keyAvailability(key({}), false)).toEqual({ allowed: true });
    expect(keyAvailability(key({ name: 'listeners', owned: 'the listeners of the nodes' }), true).reason).toBe(
      'Brokerium sets listeners from the listeners of the nodes',
    );
    expect(keyAvailability(key({ type: 'password', sensitive: true }), true).allowed).toBe(false);
    expect(keyAvailability(key({ readOnly: true, updateMode: 'read-only' }), false, 'no agents')).toEqual({
      allowed: false,
      reason: 'Static keys change in server.properties: no agents',
    });
    expect(keyAvailability(key({ readOnly: true, updateMode: 'read-only' }), true).allowed).toBe(true);
  });

  it('names update modes and defaults', () => {
    expect(updateModeLabel('read-only')).toBe('static, restarts the nodes');
    expect(updateModeLabel('cluster-wide')).toBe('dynamic, no restart');
    expect(defaultOf(key({}), '4.3')).toEqual({ value: '8', source: 'default of Kafka 4.3' });
    expect(defaultOf(key({ brokerium: { value: '3', source: 'reliability' } }), '4.3')).toEqual({
      value: '3',
      source: 'default of Brokerium for reliability',
    });
  });

  it('sums up the values of the brokers', () => {
    expect(currentSummary([], 3)).toBe('not reported');
    expect(currentSummary([{ value: '8', source: 'DEFAULT_CONFIG', brokers: [101, 102, 103] }], 3)).toBe('8 (default)');
    expect(
      currentSummary(
        [
          { value: '8', source: 'DEFAULT_CONFIG', brokers: [101, 103] },
          { value: '4', source: 'DYNAMIC_BROKER_CONFIG', brokers: [102] },
        ],
        3,
      ),
    ).toBe('8 (default) on 101, 103; 4 (dynamic for the broker) on 102');
  });

  it('filters keys by name, documentation and value', () => {
    const keys = [key({}), key({ name: 'log.retention.ms', documentation: 'How long to keep a log' })];
    const form = formFromDesired({ ...empty, cluster: { 'log.retention.ms': '1000' } });
    expect(filterKeys(keys, 'RETENTION', false, form).map((k) => k.name)).toEqual(['log.retention.ms']);
    expect(filterKeys(keys, 'requests', false, form).map((k) => k.name)).toEqual(['num.io.threads']);
    expect(filterKeys(keys, '', true, form).map((k) => k.name)).toEqual(['log.retention.ms']);
  });
});

describe('sentence', () => {
  it('starts a message of the server with a capital letter', () => {
    expect(sentence('the brokers of this cluster do not run brokerium-agent')).toBe(
      'The brokers of this cluster do not run brokerium-agent',
    );
    expect(sentence('')).toBe('');
  });
});

describe('problems', () => {
  it('reads the problems of an answer and files them by field', () => {
    const body = {
      error: { code: 'invalid_configuration', message: '2 problems' },
      problems: [
        { key: 'node.id', message: 'node.id is set by Brokerium' },
        { key: 'num.io.threads', broker: 101, message: 'broker 101: num.io.threads: must be at least 1' },
        { message: 'no key' },
      ],
    };
    const problems = problemsOf(body);
    expect(problems).toHaveLength(2);
    expect(problemsByField(problems)).toEqual({
      'node.id': 'node.id is set by Brokerium',
      'num.io.threads@101': 'broker 101: num.io.threads: must be at least 1',
    });
    expect(problemsOf(undefined)).toEqual([]);
  });
});

describe('plan', () => {
  it('reads the changes and restarts of a plan', () => {
    const plan = {
      summary: 'Apply the configuration',
      warnings: [],
      irreversible: false,
      details: {
        changes: [
          { key: 'log.retention.ms', from: '604800000 (default)', to: '86400000', kind: 'dynamic' },
          { key: 'num.io.threads', broker: 101, from: '8', to: '16', kind: 'dynamic', note: 'n' },
          { key: 'num.partitions', from: '6', to: '3', kind: 'static' },
          { key: 'bad', from: 1, to: '2', kind: 'static' },
          { key: 'bad', from: '1', to: '2', kind: 'other' },
        ],
        restart: ['lab-c1', 'lab-b101', 7],
      },
    };
    expect(planChanges(plan)).toEqual([
      { key: 'log.retention.ms', from: '604800000 (default)', to: '86400000', kind: 'dynamic' },
      { key: 'num.io.threads', broker: 101, from: '8', to: '16', kind: 'dynamic', note: 'n' },
      { key: 'num.partitions', from: '6', to: '3', kind: 'static' },
    ]);
    expect(planRestarts(plan)).toEqual(['lab-c1', 'lab-b101']);
    expect(planChanges({ summary: '', warnings: [], irreversible: false })).toEqual([]);
  });
});
