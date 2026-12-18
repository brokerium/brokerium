// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

import type { AgentCapability, AgentNode, HostFacts, KafkaLogging, NodeStatus } from '../api/types';
import { EMPTY, formatBytes, formatNumber } from './format';

/** What each capability of an agent lets Brokerium do. */
export const CAPABILITY_LABELS: Record<AgentCapability, string> = {
  'sealed-files': 'Writes files and secrets for Kafka',
  artifacts: 'Installs artifacts such as the JMX exporter',
  autostart: 'Enables the Kafka unit while the node runs',
  'host-facts': 'Reports host facts',
  paths: 'Reports several data directories and the metadata and log directories',
  logging: 'Bounds the Kafka log files',
  'sealed-config': 'Writes passwords into the Kafka configuration and creates SCRAM users when it formats the storage',
  takeover: 'Takes over the unit, configuration and installation of an adopted node',
};

/** A labeled value in the details of a node. */
export interface DetailRow {
  label: string;
  value: string;
}

/** The answer of systemctl is-enabled for the Kafka unit. */
export function unitLabel(state: string): string {
  switch (state) {
    case '':
      return 'not a systemd unit';
    case 'enabled':
      return 'enabled: starts with the host';
    case 'disabled':
      return 'disabled: does not start with the host';
    default:
      return state;
  }
}

/** A soft limit of the Kafka process: -1 is unlimited, 0 means no Kafka process runs. */
function limitLabel(limit: number): string {
  if (limit === -1) return 'unlimited';
  if (limit === 0) return 'no Kafka process';
  return formatNumber(limit);
}

/** A kernel setting; -1 when the agent cannot read it. */
function settingLabel(value: number): string {
  return value < 0 ? EMPTY : formatNumber(value);
}

/** The host facts of a node as rows, with the Java version of its status. */
export function hostFactRows(facts: HostFacts, javaVersion?: string): DetailRow[] {
  return [
    { label: 'Operating system', value: facts.os || EMPTY },
    { label: 'Kernel', value: facts.kernel || EMPTY },
    { label: 'Java', value: javaVersion || EMPTY },
    { label: 'Memory', value: facts.memoryBytes > 0 ? formatBytes(facts.memoryBytes) : EMPTY },
    { label: 'Swap', value: facts.swapBytes > 0 ? formatBytes(facts.swapBytes) : 'none' },
    { label: 'Transparent huge pages', value: facts.transparentHugepages || EMPTY },
    { label: 'net.core.rmem_max', value: settingLabel(facts.netCoreRmemMax) },
    { label: 'net.core.wmem_max', value: settingLabel(facts.netCoreWmemMax) },
    { label: 'vm.max_map_count', value: settingLabel(facts.vmMaxMapCount) },
    { label: 'vm.swappiness', value: settingLabel(facts.vmSwappiness) },
    { label: 'Open files of Kafka', value: limitLabel(facts.kafkaOpenFilesLimit) },
    { label: 'Processes of Kafka', value: limitLabel(facts.kafkaProcessesLimit) },
    { label: 'Kafka unit', value: unitLabel(facts.kafkaUnitEnabled) },
    { label: 'Kafka log files', value: `${formatNumber(facts.logDirFiles)} files, ${formatBytes(facts.logDirBytes)}` },
  ];
}

/** How the agent bounds the Kafka log files. */
export function loggingLabel(logging: KafkaLogging | undefined): string {
  if (!logging) return 'the logging configuration of the Kafka release';
  const days = logging.maxAgeDays === 1 ? '1 day' : `${logging.maxAgeDays} days`;
  return `rolled files kept ${days}, at most ${logging.maxFiles} per log`;
}

/** The directories of a node as rows, with the disk use of the data and metadata directories. */
export function directoryRows(status: NodeStatus): DetailRow[] {
  const paths = status.paths;
  if (!paths) {
    return status.kafkaDataDir ? [{ label: 'Data', value: status.kafkaDataDir }] : [];
  }
  const usage = new Map((status.directories ?? []).map((d) => [d.path, d]));
  const disk = (path: string) => {
    const d = usage.get(path);
    return d ? ` (${formatBytes(d.usedBytes)} used, ${formatBytes(d.freeBytes)} of ${formatBytes(d.totalBytes)} free)` : '';
  };
  const rows = paths.dataDirs.map((dir, i) => ({
    label: paths.dataDirs.length > 1 ? `Data ${i + 1}` : 'Data',
    value: dir + disk(dir),
  }));
  if (paths.metadataDir) {
    rows.push({
      label: 'Metadata',
      value: paths.metadataDir + (paths.dataDirs.includes(paths.metadataDir) ? '' : disk(paths.metadataDir)),
    });
  }
  rows.push(
    { label: 'Kafka logs', value: paths.logDir || EMPTY },
    { label: 'Kafka releases', value: paths.kafkaDir || EMPTY },
    { label: 'Files for Kafka', value: paths.managedDir || EMPTY },
    { label: 'Artifacts', value: paths.artifactsDir || EMPTY },
  );
  return rows;
}

/** The Kafka data and metadata directories that the agent of a node reports, one line each. */
export function reportedDirs(status: NodeStatus): string[] {
  const paths = status.paths;
  if (!paths) return status.kafkaDataDir ? [`data directory: ${status.kafkaDataDir}`] : [];
  const lines = [
    paths.dataDirs.length > 1 ? `data directories: ${paths.dataDirs.join(', ')}` : `data directory: ${paths.dataDirs.join('')}`,
  ];
  if (paths.metadataDir && !paths.dataDirs.includes(paths.metadataDir)) lines.push(`metadata directory: ${paths.metadataDir}`);
  return lines;
}

/**
 * Why a node cannot be removed yet, or null. Brokers and controllers are decommissioned first;
 * the server removes a combined node, which Brokerium does not decommission, once it left its
 * cluster.
 */
export function removalBlocker(node: AgentNode, cluster: string): string | null {
  switch (node.role) {
    case '':
    case 'combined':
      return null;
    case 'broker':
      return `Runs broker ${node.kafkaNodeId} of ${cluster}. Decommission or replace it on the Brokers tab first: that stops Kafka on the host and releases it.`;
    case 'controller':
      return `Runs controller ${node.kafkaNodeId} of ${cluster}. Remove it from the quorum on the Controllers tab first: that stops Kafka on the host and releases it.`;
    default: {
      const unhandled: never = node.role;
      return unhandled;
    }
  }
}

/** What the uninstall script removes besides the agent. */
export interface UninstallOptions {
  stopKafka: boolean;
  removeKafka: boolean;
  deleteData: boolean;
}

/** The uninstall command from the server with the options of the script. */
export function uninstallCommand(command: string, options: UninstallOptions): string {
  const flags = [
    options.stopKafka ? '--stop-kafka' : '',
    options.removeKafka ? '--remove-kafka' : '',
    options.deleteData ? '--delete-data' : '',
  ].filter((flag) => flag !== '');
  return [command, ...flags].join(' ');
}
