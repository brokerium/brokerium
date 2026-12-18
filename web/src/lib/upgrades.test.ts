// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

import { describe, expect, it } from 'vitest';

import type { KafkaDefect, UpgradeReport, UpgradeTarget } from '../api/types';
import {
  blockedTargets,
  defectsByVersion,
  defectText,
  proposedTarget,
  releaseSourceText,
  targetOptions,
} from './upgrades';

function target(version: string, allowed: boolean, latest = false): UpgradeTarget {
  const problems = allowed ? [] : [`no ${version}`];
  return { version, latest, allowed, problems, warnings: [], defects: [], minJava: 17, java: [17] };
}

const time: KafkaDefect = {
  id: 'KAFKA-20979',
  url: 'https://issues.apache.org/jira/browse/KAFKA-20979',
  summary: 'the truncation of time indexes is not flushed on clean shutdown',
  versions: ['4.3.1'],
  fixedIn: ['4.3.2', '4.4.0'],
  targetOnly: false,
};

function report(targets: UpgradeTarget[], current: Partial<UpgradeReport['current']> = {}): UpgradeReport {
  return {
    mode: 'kraft',
    current: { version: '4.3.1', versions: ['4.3.1'], nodes: [], defects: [], notes: [], ...current },
    releases: { source: 'archive', url: 'https://archive.apache.org/dist/kafka/' },
    targets,
  };
}

describe('targetOptions', () => {
  it('offers the allowed targets newest first by line', () => {
    const r = report([
      target('3.9.2', true, true),
      target('4.0.0', false),
      target('4.4.0', true, true),
      target('4.3.2', true, true),
      target('4.3.1', true),
    ]);
    expect(targetOptions(r)).toEqual([
      { group: 'Kafka 4.4', items: [{ value: '4.4.0', label: '4.4.0 (latest of 4.4)' }] },
      {
        group: 'Kafka 4.3',
        items: [
          { value: '4.3.2', label: '4.3.2 (latest of 4.3)' },
          { value: '4.3.1', label: '4.3.1' },
        ],
      },
      { group: 'Kafka 3.9', items: [{ value: '3.9.2', label: '3.9.2 (latest of 3.9)' }] },
    ]);
    expect(proposedTarget(r)).toBe('4.4.0');
  });

  it('proposes nothing without a report or an allowed target', () => {
    expect(targetOptions(undefined)).toEqual([]);
    expect(proposedTarget(report([target('4.4.0', false)]))).toBe('');
  });
});

describe('blockedTargets', () => {
  it('names the newer releases that are not offered', () => {
    const blocked = blockedTargets(
      report([target('3.9.2', true), target('4.0.0', false), target('4.4.0', false), target('4.2.2', false)]),
    );
    expect(blocked?.range).toBe('4.0.0 to 4.4.0');
    expect(blocked?.newest.problems).toEqual(['no 4.4.0']);
    expect(blockedTargets(report([target('4.4.0', false)]))?.range).toBe('4.4.0');
  });

  it('ignores refused releases older than an offered one', () => {
    expect(blockedTargets(report([target('4.3.2', false), target('4.4.0', true)]))).toBeUndefined();
    expect(blockedTargets(undefined)).toBeUndefined();
  });
});

describe('defects', () => {
  it('groups the defects of the running releases by release', () => {
    const both = { ...time, id: 'KAFKA-20732', versions: ['4.3.1', '4.2.2'] };
    const byVersion = defectsByVersion(report([], { defects: [time, both] }));
    expect(byVersion.get('4.3.1')?.map((d) => d.id)).toEqual(['KAFKA-20979', 'KAFKA-20732']);
    expect(byVersion.get('4.2.2')?.map((d) => d.id)).toEqual(['KAFKA-20732']);
  });

  it('describes a defect with its fixes and the setting that exposes a cluster', () => {
    expect(defectText(time)).toBe('the truncation of time indexes is not flushed on clean shutdown. Fixed in 4.3.2, 4.4.0.');
    expect(defectText({ ...time, fixedIn: [], setting: 'remote.log.storage.system.enable=true' })).toBe(
      'the truncation of time indexes is not flushed on clean shutdown (brokers with remote.log.storage.system.enable=true). No release fixes it yet.',
    );
  });
});

describe('releaseSourceText', () => {
  it('names the source of the release list and why the others failed', () => {
    expect(releaseSourceText({ source: 'mirror', url: 'http://mirror/kafka/' })).toBe('Releases from the mirror http://mirror/kafka/.');
    expect(releaseSourceText({ source: 'archive', error: 'mirror: http://mirror/kafka/ answered 403 Forbidden' })).toBe(
      'Releases from the Apache archive. mirror: http://mirror/kafka/ answered 403 Forbidden',
    );
    expect(releaseSourceText({ source: 'builtin' })).toBe('Releases from the list built into this version of Brokerium.');
  });
});
