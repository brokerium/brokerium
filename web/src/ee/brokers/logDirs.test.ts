// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { describe, expect, it } from 'vitest';

import type { AgentNode, Broker, LogDir, NodePaths } from '../../api/types';
import {
  type BrokerDir,
  brokerLabel,
  changesLogDirs,
  choiceLabel,
  dirChoices,
  logDirBroker,
  logDirsChange,
  moveLogDirsParams,
  movesReplicas,
  restartText,
} from './logDirs';

const GiB = 1024 * 1024 * 1024;

function logDir(path: string, dataBytes: number, usableBytes: number): LogDir {
  return { path, totalBytes: 100 * GiB, usableBytes, dataBytes, cordoned: false };
}

function broker(logDirs: LogDir[], extra: Partial<Broker> = {}): Broker {
  return {
    id: 101,
    host: 'kafka-1',
    port: 9092,
    rack: '',
    fenced: false,
    alive: true,
    cordoned: false,
    logDirs,
    diskTotalBytes: 0,
    diskUsableBytes: 0,
    dataBytes: 0,
    replicas: 0,
    leaders: 0,
    preferredLeaders: 0,
    version: '4.3.1',
    versionExact: true,
    mode: 'kraft',
    ...extra,
  };
}

function node(dataDirs: string[], extra: Partial<AgentNode> = {}, metadataDir = ''): AgentNode {
  const paths: NodePaths = {
    dataDirs,
    metadataDir,
    logDir: '/var/log/kafka',
    kafkaDir: '/opt/kafka',
    managedDir: '/var/lib/brokerium',
    artifactsDir: '/var/lib/brokerium/artifacts',
  };
  return {
    id: 'n1',
    name: 'kafka-1',
    clusterId: 'c1',
    role: 'broker',
    kafkaNodeId: 101,
    hostname: 'kafka-1',
    advertisedHost: 'kafka-1',
    rack: '',
    agentVersion: '0.5.0',
    capabilities: ['paths'],
    sealPublicKey: null,
    hostFacts: null,
    transport: 'mtls',
    status: {
      paths,
      directories: dataDirs.map((path) => ({ path, usedBytes: GiB, freeBytes: 80 * GiB, totalBytes: 81 * GiB })),
    },
    labels: null,
    providerRef: '',
    lastSeenAt: null,
    createdAt: '2026-12-01T00:00:00Z',
    connected: true,
    certNotAfter: null,
    certificateState: 'ok',
    ...extra,
  };
}

function dir(path: string, inLogDirs: boolean, dataBytes: number | null, metadata = false): BrokerDir {
  return { path, inLogDirs, dataBytes, freeBytes: 50 * GiB, metadata };
}

describe('logDirBroker', () => {
  it('lists the data directories of the agent with what the broker reports about them', () => {
    const b = broker([logDir('/data/1', 30 * GiB, 60 * GiB), logDir('/data/2', 10 * GiB, -1)]);
    const got = logDirBroker(b, [node(['/data/1', '/data/2', '/data/3'])], false);
    expect(got).toEqual({
      id: 101,
      node: 'kafka-1',
      dirs: [
        { path: '/data/1', inLogDirs: true, dataBytes: 30 * GiB, freeBytes: 60 * GiB, metadata: false },
        { path: '/data/2', inLogDirs: true, dataBytes: 10 * GiB, freeBytes: 80 * GiB, metadata: false },
        { path: '/data/3', inLogDirs: false, dataBytes: null, freeBytes: 80 * GiB, metadata: false },
      ],
    });
    expect(brokerLabel(got)).toBe('101 (kafka-1)');
  });

  it('marks the directory of the metadata log', () => {
    const b = broker([logDir('/data/1', 0, GiB), logDir('/data/2', 0, GiB)]);
    const metadata = (n: AgentNode, docker = false) =>
      logDirBroker(b, [n], docker)
        .dirs.filter((d) => d.metadata)
        .map((d) => d.path);
    expect(metadata(node(['/data/1', '/data/2'], {}, '/data/2'))).toEqual(['/data/2']);
    expect(metadata(node(['/data/1', '/data/2'], {}, '/meta'))).toEqual([]);
    expect(metadata(node(['/data/1', '/data/2'], { role: 'combined' }))).toEqual(['/data/1']);
    expect(metadata(node(['/data/1', '/data/2']))).toEqual([]);
    expect(metadata(node(['/data/1', '/data/2'], { role: 'combined', capabilities: [] }, '/data/2'), true)).toEqual([
      '/data/1',
    ]);
  });

  it('says why move-log-dirs refuses a broker', () => {
    const b = broker([logDir('/data/1', 0, GiB)]);
    const reason = (br: Broker, nodes: AgentNode[], docker = false) => logDirBroker(br, nodes, docker).unavailable;
    expect(reason(b, [node(['/data/1'], { role: 'controller' })])).toBe('Broker 101 does not run on a node of Brokerium.');
    expect(reason(b, [node(['/data/1'], { status: { adopted: true } })])).toBe(
      'kafka-1 keeps the server.properties of its operator (adopted node).',
    );
    expect(reason(b, [node(['/data/1'], { capabilities: [], agentVersion: '0.4.0' })])).toBe(
      'kafka-1 runs brokerium-agent 0.4.0, which does not report its directories: upgrade the agent first.',
    );
    expect(reason(b, [node([], { capabilities: [] })], true)).toBe('The agent of kafka-1 does not report its data directories.');
    expect(reason(broker([logDir('/data/1', 0, GiB)], { fenced: true }), [node(['/data/1'])])).toBe(
      'Broker 101 does not serve; its log directories change while it does.',
    );
    expect(reason(broker([]), [node(['/data/1'])])).toBe('Broker 101 does not report its log directories.');
    expect(reason(broker([{ ...logDir('/data/1', 0, GiB), error: 'KAFKA_STORAGE_ERROR' }]), [node(['/data/1'])])).toBe(
      'The log directory /data/1 of broker 101 is offline: KAFKA_STORAGE_ERROR.',
    );
    expect(reason(b, [node(['/data/2'])])).toBe(
      'Broker 101 uses /data/1, which its agent does not report as a data directory.',
    );
    expect(reason(b, [node(['/data/1'])])).toBeUndefined();
  });
});

describe('directory choices', () => {
  it('offers adding directories outside log.dirs and keeps the metadata directory', () => {
    expect(dirChoices(dir('/data/3', false, null))).toEqual(['unchanged', 'add']);
    expect(dirChoices(dir('/data/1', true, 0))).toEqual(['unchanged', 'empty', 'retire']);
    expect(dirChoices(dir('/data/1', true, 0, true))).toEqual(['unchanged', 'empty']);
  });

  it('names the choices', () => {
    expect(choiceLabel('unchanged', dir('/data/1', true, 0))).toBe('Keep');
    expect(choiceLabel('unchanged', dir('/data/3', false, null))).toBe('Not used');
    expect((['add', 'empty', 'retire'] as const).map((c) => choiceLabel(c, dir('/data/1', true, 0)))).toEqual(['Add', 'Empty', 'Retire']);
  });
});

describe('logDirsChange', () => {
  const dirs = [dir('/data/1', true, 30 * GiB, true), dir('/data/2', true, 10 * GiB), dir('/data/3', false, null)];

  it('adds and retires directories with two restarts', () => {
    const change = logDirsChange(dirs, { '/data/2': 'retire', '/data/3': 'add' });
    expect(change).toEqual({
      add: ['/data/3'],
      retire: ['/data/2'],
      empty: [],
      logDirs: ['/data/1', '/data/3'],
      dataToMoveBytes: 10 * GiB,
      restarts: 2,
    });
    expect(changesLogDirs(change)).toBe(true);
    expect(movesReplicas(change)).toBe(true);
    expect(restartText(change)).toBe('The broker restarts twice: with the added directories, then without the retired ones.');
  });

  it('moves replicas between the directories of log.dirs without a restart', () => {
    const change = logDirsChange(dirs, { '/data/1': 'empty' });
    expect(change.logDirs).toEqual(['/data/1', '/data/2']);
    expect(change.empty).toEqual(['/data/1']);
    expect(change.dataToMoveBytes).toBe(30 * GiB);
    expect(restartText(change)).toBe('No restart: the replicas move while the broker runs.');
  });

  it('restarts once to add or to retire directories', () => {
    expect(restartText(logDirsChange(dirs, { '/data/3': 'add' }))).toBe('The broker restarts once, with the added directories.');
    const retire = logDirsChange(dirs, { '/data/2': 'retire' });
    expect(movesReplicas(retire)).toBe(true);
    expect(restartText(retire)).toBe('The broker restarts once, without the retired directories.');
  });

  it('ignores choices that a directory does not offer', () => {
    const change = logDirsChange(dirs, { '/data/1': 'retire', '/data/2': 'add', '/data/3': 'empty' });
    expect(changesLogDirs(change)).toBe(false);
    expect(change.logDirs).toEqual(['/data/1', '/data/2']);
    expect(change.error).toBeUndefined();
  });

  it('needs a directory that keeps the replicas', () => {
    expect(logDirsChange(dirs, { '/data/1': 'empty', '/data/2': 'retire' }).error).toBe(
      'At least one directory has to keep the replicas of the broker.',
    );
    expect(logDirsChange(dirs, { '/data/1': 'empty', '/data/2': 'retire', '/data/3': 'add' }).error).toBeUndefined();
  });
});

describe('moveLogDirsParams', () => {
  const dirs = [dir('/data/1', true, GiB), dir('/data/2', true, GiB), dir('/data/3', false, null)];

  it('sends the chosen directories only', () => {
    expect(moveLogDirsParams(101, logDirsChange(dirs, { '/data/3': 'add' }), '')).toEqual({ brokerId: 101, addDirs: ['/data/3'] });
    expect(moveLogDirsParams(101, logDirsChange(dirs, { '/data/1': 'retire', '/data/2': 'empty' }), '')).toEqual({
      brokerId: 101,
      retireDirs: ['/data/1'],
      emptyDirs: ['/data/2'],
    });
  });

  it('throttles moves in MiB/s and leaves the throttle out without moves', () => {
    expect(moveLogDirsParams(101, logDirsChange(dirs, { '/data/2': 'empty' }), 20)).toEqual({
      brokerId: 101,
      emptyDirs: ['/data/2'],
      throttleBytesPerSec: 20 * 1024 * 1024,
    });
    expect(moveLogDirsParams(101, logDirsChange(dirs, { '/data/3': 'add' }), 20)).toEqual({ brokerId: 101, addDirs: ['/data/3'] });
  });
});
