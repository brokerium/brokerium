// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { describe, expect, it } from 'vitest';

import type { JmxExporter } from '../api/monitoring';
import { bindLabel, exporterSummary, installAvailability } from './exporter';

const none: JmxExporter = { installed: false, latest: '1.7.0', targets: [] };
const target = { address: 'kafka-1:9141', node: 'kafka-1', nodeId: 'n1', role: 'broker', kafkaNodeId: 101, version: '1.7.0' };

describe('exporter', () => {
  it('sums up the exporter of a cluster', () => {
    expect(exporterSummary(none)).toMatch(/can install the JMX exporter 1.7.0/);
    expect(exporterSummary({ ...none, unavailable: 'the cluster has no nodes that Brokerium runs' })).toBe(
      'the cluster has no nodes that Brokerium runs',
    );
    expect(exporterSummary({ ...none, targets: [target] })).toMatch(/still have the JMX exporter/);
    expect(exporterSummary({ ...none, installed: true, version: '1.7.0', port: 9141, bind: 'all', targets: [target] })).toBe(
      'Brokerium runs the JMX exporter 1.7.0 on 1 node, listening on every address of the host. The default selector and the service discovery of GET /metrics/targets list it.',
    );
  });

  it('names the binds', () => {
    expect(bindLabel('node')).toBe('the address each node advertises');
  });

  it('refuses the installation where the cluster rules it out', () => {
    expect(installAvailability(none, { allowed: true })).toEqual({ allowed: true });
    expect(installAvailability({ ...none, unavailable: 'kafka-2 runs brokerium-agent 0.4.0' }, { allowed: true })).toEqual({
      allowed: false,
      reason: 'kafka-2 runs brokerium-agent 0.4.0',
    });
    expect(installAvailability(none, { allowed: false, reason: 'operators plan operations' })).toEqual({
      allowed: false,
      reason: 'operators plan operations',
    });
  });
});
