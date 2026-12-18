// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { describe, expect, it } from 'vitest';

import type { OperationPlan } from '../../api/types';
import type { ConfigurationKey } from '../api/configuration';
import { type ConfigurationForm, formErrors, formFromDesired, heapSourceLabel, without } from './configuration';
import {
  KAFKA_CLUSTER_ID,
  kafkaClusterIdError,
  newClusterErrors,
  newClusterParams,
  planKafkaClusterId,
  planStartConfiguration,
  randomKafkaClusterId,
  sectionState,
  startValues,
  unknownKeys,
} from './newCluster';

function key(name: string, type: string): ConfigurationKey {
  return { name, type, default: null, documentation: '', sensitive: false, readOnly: false, current: [] };
}

const catalog = {
  keys: new Map([key('num.partitions', 'int'), key('auto.create.topics.enable', 'boolean')].map((k) => [k.name, k])),
  line: '4.3',
};

function form(cluster: Record<string, string>, brokerHeap = { xms: '', xmx: '' }): ConfigurationForm {
  return { ...formFromDesired({ cluster, brokers: {}, brokerHeap: '', controllerHeap: '', logging: null }), brokerHeap };
}

describe('cluster id', () => {
  it('takes ids in the form of Kafka', () => {
    for (const id of ['', '7K6Qjf0GRFOfM4h4aB_tsQ', ' 7K6Qjf0GRFOfM4h4aB_tsQ ', '-K6Qjf0GRFOfM4h4aB_tsw', 'AAAAAAAAAAAAAAAAAAAAAg']) {
      expect(kafkaClusterIdError(id), id).toBeUndefined();
    }
  });

  it('refuses what kafka-storage format would not take', () => {
    expect(kafkaClusterIdError('7K6Qjf0GRFOfM4h4aB_ts')).toMatch(/22 characters/);
    expect(kafkaClusterIdError('7K6Qjf0GRFOfM4h4aB_tsQ==')).toMatch(/22 characters/);
    expect(kafkaClusterIdError('7K6Qjf0GRFOfM4h4aB+tsQ')).toMatch(/22 characters/);
    expect(kafkaClusterIdError('7K6Qjf0GRFOfM4h4aB_tsR')).toMatch(/A, Q, g or w/);
    expect(kafkaClusterIdError('AAAAAAAAAAAAAAAAAAAAAA')).toMatch(/zero id/);
    expect(kafkaClusterIdError('AAAAAAAAAAAAAAAAAAAAAQ')).toMatch(/metadata topic/);
  });

  it('generates ids that Kafka takes and that do not start with -', () => {
    const ids = new Set(Array.from({ length: 200 }, randomKafkaClusterId));
    expect(ids.size).toBe(200);
    for (const id of ids) {
      expect(id).toHaveLength(22);
      expect(id.startsWith('-')).toBe(false);
      expect(kafkaClusterIdError(id)).toBeUndefined();
    }
  });
});

describe('values of a new cluster', () => {
  it('flags the keys that the catalog of the release does not list', () => {
    const f = form({ 'num.partitions': '4', 'log.message.format.version': '3.0', 'gone.key': ' ' });
    expect(unknownKeys(f, catalog.keys).map((k) => [k.name, k.unknown])).toEqual([['log.message.format.version', true]]);
    expect(newClusterErrors(f, '', catalog)).toEqual({ 'log.message.format.version': 'Not a broker key of Kafka 4.3; clear it' });
  });

  it('checks values, heaps and the cluster id, and only heaps and the id without the catalog', () => {
    const f = form({ 'num.partitions': 'four', 'auto.create.topics.enable': 'TRUE' }, { xms: '2g', xmx: '' });
    expect(newClusterErrors(f, 'short', catalog)).toEqual({
      'num.partitions': 'A whole number',
      brokerHeap: 'Set both the initial and the maximum heap, for example 1g and 1g',
      [KAFKA_CLUSTER_ID]: '22 characters of A-Z, a-z, 0-9, - and _, as kafka-storage random-uuid prints them',
    });
    expect(Object.keys(newClusterErrors(f, 'short', undefined)).sort()).toEqual(['brokerHeap', KAFKA_CLUSTER_ID]);
    expect(formErrors(f, catalog.keys)).toEqual({
      'num.partitions': 'A whole number',
      brokerHeap: 'Set both the initial and the maximum heap, for example 1g and 1g',
    });
  });

  it('plans only what the form sets', () => {
    expect(newClusterParams(form({ 'num.partitions': ' ' }), ' ')).toEqual({});
    expect(newClusterParams(form({ 'num.partitions': ' 4 ' }, { xms: '1g', xmx: '2g' }), ' 7K6Qjf0GRFOfM4h4aB_tsQ')).toEqual({
      configuration: { cluster: { 'num.partitions': '4' }, brokerHeap: '-Xms1g -Xmx2g' },
      kafkaClusterId: '7K6Qjf0GRFOfM4h4aB_tsQ',
    });
  });

  it('counts the values that a section sets and those to correct', () => {
    const f = form({ 'num.partitions': '4', 'auto.create.topics.enable': '' });
    expect(sectionState(['num.partitions', 'auto.create.topics.enable'], f, { 'num.partitions': 'A whole number' })).toEqual({
      set: 1,
      invalid: 1,
    });
  });

  it('names where the default heaps come from', () => {
    expect(heapSourceLabel('lab')).toBe('value of the lab of Docker clusters');
    expect(heapSourceLabel(undefined)).toBe('default of kafka-server-start.sh');
    expect(without({ a: 'x', b: 'y' }, 'a')).toEqual({ b: 'y' });
  });
});

describe('plans of bootstrap-cluster', () => {
  const plan = (details: Record<string, unknown>): OperationPlan => ({ summary: '', warnings: [], irreversible: false, details });

  it('reads the cluster id and the configuration from the details', () => {
    const p = plan({
      kafkaClusterId: '7K6Qjf0GRFOfM4h4aB_tsQ',
      configuration: {
        cluster: { 'num.partitions': '4', 'log.retention.ms': '3600000' },
        brokers: { '102': { 'log.cleaner.backoff.ms': '1' }, '101': { 'log.cleaner.backoff.ms': '2' }, bad: 3 },
        brokerHeap: '-Xms1g -Xmx1g',
      },
    });
    expect(planKafkaClusterId(p)).toBe('7K6Qjf0GRFOfM4h4aB_tsQ');
    const cfg = planStartConfiguration(p);
    expect(cfg && startValues(cfg)).toEqual([
      { key: 'log.retention.ms', scope: 'cluster', value: '3600000' },
      { key: 'num.partitions', scope: 'cluster', value: '4' },
      { key: 'log.cleaner.backoff.ms', scope: 'broker 101', value: '2' },
      { key: 'log.cleaner.backoff.ms', scope: 'broker 102', value: '1' },
      { key: 'brokerHeap', scope: 'cluster', value: '-Xms1g -Xmx1g' },
    ]);
  });

  it('ignores plans without them', () => {
    expect(planStartConfiguration(plan({}))).toBeUndefined();
    expect(planStartConfiguration(plan({ configuration: 'x' }))).toBeUndefined();
    expect(planKafkaClusterId(plan({ kafkaClusterId: 7 }))).toBeUndefined();
  });
});
