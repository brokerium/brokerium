// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import type { AgentNode, OperationPlan } from '../../api/types';
import type { Availability } from '../../lib/capabilities';

/** The operation that takes adopted nodes over. */
export const TAKEOVER_TYPE = 'takeover-nodes';

export type TakeoverChange = 'kept' | 'changed' | 'added' | 'removed';

/** A line of the diff of a node: what the operator's node has and what it gets once it is taken over. */
export interface TakeoverRow {
  key: string;
  from: string;
  to: string;
  change: TakeoverChange;
  /** The values are sealed and never shown. */
  secret: boolean;
  note?: string;
}

/** The diff of one node in the plan of takeover-nodes. */
export interface TakeoverNodeDiff {
  node: string;
  name: string;
  nodeId: number;
  role: string;
  configPath: string;
  unit: string;
  version: string;
  properties: TakeoverRow[];
  process: TakeoverRow[];
}

function isChange(v: unknown): v is TakeoverChange {
  return v === 'kept' || v === 'changed' || v === 'added' || v === 'removed';
}

function parseRows(raw: unknown): TakeoverRow[] {
  if (!Array.isArray(raw)) return [];
  const out: TakeoverRow[] = [];
  for (const r of raw) {
    if (typeof r !== 'object' || r === null) continue;
    const { key, from, to, change, secret, note } = r as Record<string, unknown>;
    if (typeof key !== 'string' || !isChange(change)) continue;
    out.push({
      key,
      from: typeof from === 'string' ? from : '',
      to: typeof to === 'string' ? to : '',
      change,
      secret: secret === true,
      ...(typeof note === 'string' && note !== '' ? { note } : {}),
    });
  }
  return out;
}

/** The diffs of the nodes in a plan of takeover-nodes, in the order they are taken over. */
export function planNodeDiffs(plan: OperationPlan): TakeoverNodeDiff[] {
  const raw = plan.details?.nodes;
  if (!Array.isArray(raw)) return [];
  const out: TakeoverNodeDiff[] = [];
  for (const n of raw) {
    if (typeof n !== 'object' || n === null) continue;
    const d = n as Record<string, unknown>;
    if (typeof d.node !== 'string' || typeof d.name !== 'string' || typeof d.nodeId !== 'number') continue;
    const text = (v: unknown) => (typeof v === 'string' ? v : '');
    out.push({
      node: d.node,
      name: d.name,
      nodeId: d.nodeId,
      role: text(d.role),
      configPath: text(d.configPath),
      unit: text(d.unit),
      version: text(d.version),
      properties: parseRows(d.properties),
      process: parseRows(d.process),
    });
  }
  return out;
}

/** The rows that change, unless all are wanted. */
export function visibleRows(rows: TakeoverRow[], all: boolean): TakeoverRow[] {
  return all ? rows : rows.filter((r) => r.change !== 'kept' || r.secret);
}

/** How many rows of a node change. */
export function changedCount(rows: TakeoverRow[]): number {
  return rows.filter((r) => r.change !== 'kept').length;
}

export function changeLabel(change: TakeoverChange): string {
  switch (change) {
    case 'kept':
      return 'kept';
    case 'changed':
      return 'changed';
    case 'added':
      return 'added';
    case 'removed':
      return 'removed';
    default: {
      const unknown: never = change;
      return unknown;
    }
  }
}

export function changeColor(change: TakeoverChange): string {
  switch (change) {
    case 'kept':
      return 'gray';
    case 'changed':
      return 'yellow';
    case 'added':
      return 'teal';
    case 'removed':
      return 'red';
    default: {
      const unknown: never = change;
      return unknown;
    }
  }
}

/** The adopted nodes of a cluster that run a Kafka node, ordered by node id. */
export function adoptedNodes(nodes: AgentNode[], clusterId: string): AgentNode[] {
  return nodes
    .filter((n) => n.clusterId === clusterId && n.kafkaNodeId !== null && n.role !== '' && n.status.adopted === true)
    .sort((a, b) => (a.kafkaNodeId ?? 0) - (b.kafkaNodeId ?? 0));
}

/** Whether the chosen nodes can be taken over: they need an agent with the capability takeover. */
export function takeoverAvailability(planned: Availability, chosen: AgentNode[]): Availability {
  if (!planned.allowed) return planned;
  if (chosen.length === 0) return { allowed: false, reason: 'Choose the adopted nodes to take over' };
  const old = chosen.filter((n) => !n.capabilities.includes('takeover'));
  if (old.length > 0) {
    return {
      allowed: false,
      reason: `${old.map((n) => n.name).join(', ')}: run the install command again with BROKERIUM_AGENT_TAKEOVER_UNIT, so that the agent can switch the unit`,
    };
  }
  return { allowed: true };
}
