// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

import { describe, expect, it } from 'vitest';

import type { AgentNode, HostFacts } from '../api/types';
import {
  directoryRows,
  hostFactRows,
  loggingLabel,
  removalBlocker,
  reportedDirs,
  uninstallCommand,
  unitLabel,
} from './nodes';

function node(role: AgentNode['role'], kafkaNodeId: number | null): AgentNode {
  return {
    id: 'n1',
    name: 'kafka-1',
    clusterId: role ? 'c1' : null,
    role,
    kafkaNodeId,
    hostname: 'kafka-1',
    advertisedHost: 'kafka-1',
    rack: '',
    agentVersion: '0.3.2',
    capabilities: [],
    sealPublicKey: null,
    hostFacts: null,
    transport: 'mtls',
    status: {},
    labels: null,
    providerRef: '',
    lastSeenAt: null,
    createdAt: '2026-11-20T00:00:00Z',
    connected: false,
    certNotAfter: null,
    certificateState: '',
  };
}

describe('removalBlocker', () => {
  it('lets unassigned and combined nodes go to the server', () => {
    expect(removalBlocker(node('', null), 'prod')).toBeNull();
    expect(removalBlocker(node('combined', 1), 'prod')).toBeNull();
  });

  it('asks to decommission brokers and controllers first, connected or not', () => {
    expect(removalBlocker(node('broker', 101), 'prod')).toBe(
      'Runs broker 101 of prod. Decommission or replace it on the Brokers tab first: that stops Kafka on the host and releases it.',
    );
    expect(removalBlocker(node('controller', 1), 'prod')).toContain('Remove it from the quorum on the Controllers tab first');
  });
});

const facts: HostFacts = {
  collectedMs: 1797589100295,
  os: 'Debian GNU/Linux 13 (trixie)',
  kernel: '6.12.48-1-amd64',
  memoryBytes: 16 * 1024 ** 3,
  swapBytes: 0,
  transparentHugepages: 'madvise',
  netCoreRmemMax: 212992,
  netCoreWmemMax: 4194304,
  vmMaxMapCount: 262144,
  vmSwappiness: -1,
  kafkaOpenFilesLimit: 1000000,
  kafkaProcessesLimit: -1,
  kafkaUnitEnabled: 'enabled',
  kafkaJars: ['kafka-clients-4.4.0.jar'],
  logDirBytes: 1536,
  logDirFiles: 7,
};

describe('host facts', () => {
  it('names limits, missing values and the state of the unit', () => {
    const rows = Object.fromEntries(hostFactRows(facts, '21.0.8').map((r) => [r.label, r.value]));
    expect(rows).toMatchObject({
      'Operating system': 'Debian GNU/Linux 13 (trixie)',
      Java: '21.0.8',
      Memory: '16 GiB',
      Swap: 'none',
      'vm.max_map_count': '262,144',
      'vm.swappiness': '—',
      'Open files of Kafka': '1,000,000',
      'Processes of Kafka': 'unlimited',
      'Kafka unit': 'enabled: starts with the host',
      'Kafka log files': '7 files, 1.5 KiB',
    });
    expect(hostFactRows({ ...facts, kafkaOpenFilesLimit: 0 }).find((r) => r.label === 'Open files of Kafka')?.value).toBe(
      'no Kafka process',
    );
    expect(unitLabel('')).toBe('not a systemd unit');
    expect(unitLabel('masked')).toBe('masked');
  });

  it('describes the bounded log files', () => {
    expect(loggingLabel({ maxAgeDays: 7, maxFiles: 100 })).toBe('rolled files kept 7 days, at most 100 per log');
    expect(loggingLabel(undefined)).toBe('the logging configuration of the Kafka release');
  });
});

describe('directoryRows', () => {
  it('lists every directory with the disk use of the data', () => {
    const rows = directoryRows({
      kafkaDataDir: '/data/1',
      paths: {
        dataDirs: ['/data/1', '/data/2'],
        metadataDir: '/meta',
        logDir: '/var/log/kafka',
        kafkaDir: '/opt/brokerium/kafka',
        managedDir: '/var/lib/brokerium-agent/kafka',
        artifactsDir: '/opt/brokerium/artifacts',
      },
      directories: [{ path: '/data/1', usedBytes: 1024, freeBytes: 2048, totalBytes: 4096 }],
    });
    expect(rows.map((r) => r.label)).toEqual(['Data 1', 'Data 2', 'Metadata', 'Kafka logs', 'Kafka releases', 'Files for Kafka', 'Artifacts']);
    expect(rows[0].value).toBe('/data/1 (1 KiB used, 2 KiB of 4 KiB free)');
    expect(rows[1].value).toBe('/data/2');
  });

  it('shows the data directory of agents before 0.5.0', () => {
    expect(directoryRows({ kafkaDataDir: '/var/lib/kafka/data' })).toEqual([{ label: 'Data', value: '/var/lib/kafka/data' }]);
    expect(directoryRows({})).toEqual([]);
  });
});

describe('reportedDirs', () => {
  const paths = { metadataDir: '', logDir: '/logs', kafkaDir: '/opt/kafka', managedDir: '/m', artifactsDir: '/a' };

  it('lists the data directories and a metadata directory apart from them', () => {
    expect(reportedDirs({ paths: { ...paths, dataDirs: ['/data/1', '/data/2'], metadataDir: '/meta' } })).toEqual([
      'data directories: /data/1, /data/2',
      'metadata directory: /meta',
    ]);
    expect(reportedDirs({ paths: { ...paths, dataDirs: ['/data/1', '/data/2'], metadataDir: '/data/2' } })).toEqual([
      'data directories: /data/1, /data/2',
    ]);
    expect(reportedDirs({ paths: { ...paths, dataDirs: ['/data'] } })).toEqual(['data directory: /data']);
  });

  it('shows the data directory of agents before 0.5.0', () => {
    expect(reportedDirs({ kafkaDataDir: '/var/lib/kafka/data' })).toEqual(['data directory: /var/lib/kafka/data']);
    expect(reportedDirs({})).toEqual([]);
  });
});

describe('uninstallCommand', () => {
  const base = 'curl -fsSL https://brokerium.example.com/api/v1/agent/uninstall.sh | sudo sh -s --';

  it('adds the chosen options', () => {
    expect(uninstallCommand(base, { stopKafka: false, removeKafka: false, deleteData: false })).toBe(base);
    expect(uninstallCommand(base, { stopKafka: true, removeKafka: false, deleteData: true })).toBe(
      `${base} --stop-kafka --delete-data`,
    );
    expect(uninstallCommand(base, { stopKafka: true, removeKafka: true, deleteData: true })).toBe(
      `${base} --stop-kafka --remove-kafka --delete-data`,
    );
  });
});
