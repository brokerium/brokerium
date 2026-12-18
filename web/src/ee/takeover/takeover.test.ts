// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { describe, expect, it } from 'vitest';

import type { AgentNode, OperationPlan } from '../../api/types';
import {
  adoptedNodes,
  changeColor,
  changedCount,
  changeLabel,
  planNodeDiffs,
  takeoverAvailability,
  visibleRows,
} from './takeover';

function node(name: string, overrides: Partial<AgentNode> = {}): AgentNode {
  return {
    id: `id-${name}`,
    name,
    clusterId: 'c1',
    role: 'broker',
    kafkaNodeId: 101,
    hostname: name,
    advertisedHost: name,
    rack: '',
    agentVersion: '0.5.0',
    capabilities: ['takeover'],
    sealPublicKey: null,
    hostFacts: null,
    transport: 'mtls',
    status: { adopted: true } as AgentNode['status'],
    labels: null,
    providerRef: '',
    lastSeenAt: null,
    createdAt: '2026-12-18T00:00:00Z',
    connected: true,
    certNotAfter: null,
    certificateState: 'ok',
    ...overrides,
  };
}

const plan = {
  summary: 'Take over 1 node(s)',
  warnings: [],
  irreversible: true,
  dataToMoveBytes: 0,
  details: {
    nodes: [
      {
        node: 'n2',
        name: 'kafka-b1',
        nodeId: 101,
        role: 'broker',
        configPath: '/etc/kafka/server.properties',
        unit: 'kafka.service',
        version: '3.9.1',
        properties: [
          { key: 'num.io.threads', from: '8', to: '8', change: 'kept' },
          { key: 'listeners', from: 'PLAINTEXT://:9092', to: 'PLAINTEXT://0.0.0.0:9092', change: 'changed', note: 'from the listeners' },
          { key: 'password.encoder.secret', from: '(secret)', to: '(secret)', change: 'kept', secret: true },
          { key: 'bad', change: 'moved' },
        ],
        process: [{ key: 'unit', from: 'kafka.service', to: 'brokerium-kafka.service', change: 'changed' }],
      },
      { name: 'no id' },
    ],
  },
} as unknown as OperationPlan;

describe('takeover plans', () => {
  it('reads the diff of every node', () => {
    const diffs = planNodeDiffs(plan);
    expect(diffs).toHaveLength(1);
    expect(diffs[0]?.properties.map((r) => r.key)).toEqual(['num.io.threads', 'listeners', 'password.encoder.secret']);
    expect(diffs[0]?.properties[1]?.note).toBe('from the listeners');
    expect(diffs[0]?.process[0]?.to).toBe('brokerium-kafka.service');
    expect(planNodeDiffs({ ...plan, details: {} })).toEqual([]);
  });

  it('shows the changes and the secrets unless all rows are wanted', () => {
    const rows = planNodeDiffs(plan)[0]?.properties ?? [];
    expect(visibleRows(rows, false).map((r) => r.key)).toEqual(['listeners', 'password.encoder.secret']);
    expect(visibleRows(rows, true)).toHaveLength(3);
    expect(changedCount(rows)).toBe(1);
    expect(changeLabel('removed')).toBe('removed');
    expect(changeColor('added')).toBe('teal');
  });
});

describe('takeover of adopted nodes', () => {
  it('offers the adopted nodes of the cluster by node id', () => {
    const nodes = [
      node('b2', { kafkaNodeId: 102 }),
      node('c1', { role: 'controller', kafkaNodeId: 1 }),
      node('managed', { kafkaNodeId: 103, status: { adopted: false } as AgentNode['status'] }),
      node('other', { clusterId: 'c2' }),
      node('free', { role: '', kafkaNodeId: null }),
    ];
    expect(adoptedNodes(nodes, 'c1').map((n) => n.name)).toEqual(['c1', 'b2']);
  });

  it('needs agents with the capability takeover', () => {
    const allowed = { allowed: true };
    expect(takeoverAvailability(allowed, [node('b1')])).toEqual({ allowed: true });
    expect(takeoverAvailability(allowed, []).allowed).toBe(false);
    const old = takeoverAvailability(allowed, [node('b1', { capabilities: [] })]);
    expect(old.allowed).toBe(false);
    expect(old.reason).toContain('BROKERIUM_AGENT_TAKEOVER_UNIT');
    expect(takeoverAvailability({ allowed: false, reason: 'license' }, [node('b1')])).toEqual({ allowed: false, reason: 'license' });
  });
});
