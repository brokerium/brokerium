// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import type { Availability } from '../../lib/capabilities';
import type { ExporterBind, JmxExporter } from '../api/monitoring';

/** The port of the exporter unless the plan names another. */
export const DEFAULT_EXPORTER_PORT = 9141;

export function bindLabel(bind: ExporterBind): string {
  switch (bind) {
    case 'all':
      return 'every address of the host';
    case 'node':
      return 'the address each node advertises';
    default: {
      const exhaustive: never = bind;
      return exhaustive;
    }
  }
}

/** One line about the exporter of a cluster. */
export function exporterSummary(exporter: JmxExporter): string {
  if (exporter.installed) {
    const targets = exporter.targets.length;
    const listen = exporter.bind ? `, listening on ${bindLabel(exporter.bind)}` : '';
    const nodes = targets === 1 ? '1 node' : `${targets} nodes`;
    return (
      `Brokerium runs the JMX exporter ${exporter.version} on ${nodes}${listen}. ` +
      `The default selector and the service discovery of GET /metrics/targets list ${targets === 1 ? 'it' : 'them'}.`
    );
  }
  if (exporter.targets.length > 0) {
    return 'Some nodes still have the JMX exporter that Brokerium installed; remove it to delete it from them.';
  }
  if (exporter.unavailable) return exporter.unavailable;
  return `Brokerium can install the JMX exporter ${exporter.latest} on the nodes it runs and restart them one at a time.`;
}

/** Whether the exporter can be installed: the planner's verdict, unless the cluster rules it out. */
export function installAvailability(exporter: JmxExporter, planner: Availability): Availability {
  if (!planner.allowed) return planner;
  if (exporter.unavailable) return { allowed: false, reason: exporter.unavailable };
  return planner;
}
