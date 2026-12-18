// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import type { AgentNode, Broker } from '../../api/types';

export const MOVE_LOG_DIRS = 'move-log-dirs';

const MiB = 1024 * 1024;

/** The parameters of move-log-dirs. */
export interface MoveLogDirsParams {
  brokerId: number;
  addDirs?: string[];
  retireDirs?: string[];
  emptyDirs?: string[];
  throttleBytesPerSec?: number;
}

/**
 * What move-log-dirs does with a data directory of the host of a broker: unchanged leaves it in or
 * out of log.dirs, added directories join log.dirs, and the replicas of the broker leave emptied
 * directories, which stay in log.dirs, and retired ones, which then leave it.
 */
export type DirChoice = 'unchanged' | 'add' | 'empty' | 'retire';

/** A data directory that the agent of a broker reports. */
export interface BrokerDir {
  path: string;
  /** The broker runs with it: it is in log.dirs. */
  inLogDirs: boolean;
  /** Bytes of the replicas of the broker in it; null outside log.dirs. */
  dataBytes: number | null;
  /** Free bytes that the broker or else the agent reports; null when neither does. */
  freeBytes: number | null;
  /** Holds the metadata log, so it stays in log.dirs. */
  metadata: boolean;
}

/** A broker of the cluster as the form of move-log-dirs sees it. */
export interface LogDirBroker {
  id: number;
  /** The node of Brokerium that runs the broker; empty when there is none. */
  node: string;
  /** The data directories that the agent of the node reports, in its order. */
  dirs: BrokerDir[];
  /** Why move-log-dirs cannot change the broker; undefined when it can. */
  unavailable?: string;
}

/**
 * The broker with the data directories that its agent reports, or why move-log-dirs refuses it.
 * The metadata log lives in the metadata directory of an agent host, else in the first directory
 * of log.dirs, which a controller keeps.
 */
export function logDirBroker(broker: Broker, nodes: readonly AgentNode[], docker: boolean): LogDirBroker {
  const node = nodes.find((n) => n.kafkaNodeId === broker.id && (n.role === 'broker' || n.role === 'combined'));
  const refused = (unavailable: string): LogDirBroker => ({ id: broker.id, node: node?.name ?? '', dirs: [], unavailable });
  if (!node) return refused(`Broker ${broker.id} does not run on a node of Brokerium.`);
  if (node.status.adopted) return refused(`${node.name} keeps the server.properties of its operator (adopted node).`);
  if (!docker && !node.capabilities.includes('paths')) {
    return refused(
      `${node.name} runs brokerium-agent ${node.agentVersion || 'before 0.5.0'}, which does not report its directories: upgrade the agent first.`,
    );
  }
  const paths = node.status.paths;
  if (!paths || paths.dataDirs.length === 0) return refused(`The agent of ${node.name} does not report its data directories.`);
  if (!broker.alive || broker.fenced) return refused(`Broker ${broker.id} does not serve; its log directories change while it does.`);
  const live = broker.logDirs ?? [];
  if (live.length === 0) return refused(`Broker ${broker.id} does not report its log directories.`);
  const offline = live.find((d) => d.error);
  if (offline) return refused(`The log directory ${offline.path} of broker ${broker.id} is offline: ${offline.error}.`);
  const unreported = live.find((d) => !paths.dataDirs.includes(d.path));
  if (unreported) {
    return refused(`Broker ${broker.id} uses ${unreported.path}, which its agent does not report as a data directory.`);
  }

  const usage = new Map((node.status.directories ?? []).map((d) => [d.path, d.freeBytes]));
  const metadataDir = docker ? '' : paths.metadataDir;
  const first = paths.dataDirs.find((path) => live.some((d) => d.path === path));
  const dirs = paths.dataDirs.map((path): BrokerDir => {
    const dir = live.find((d) => d.path === path);
    return {
      path,
      inLogDirs: dir !== undefined,
      dataBytes: dir ? dir.dataBytes : null,
      freeBytes: dir && dir.usableBytes >= 0 ? dir.usableBytes : (usage.get(path) ?? null),
      metadata: metadataDir ? path === metadataDir : node.role !== 'broker' && path === first,
    };
  });
  return { id: broker.id, node: node.name, dirs };
}

export function brokerLabel(broker: LogDirBroker): string {
  return broker.node ? `${broker.id} (${broker.node})` : String(broker.id);
}

/** The choices that the form offers for a directory. */
export function dirChoices(dir: BrokerDir): DirChoice[] {
  if (!dir.inLogDirs) return ['unchanged', 'add'];
  return dir.metadata ? ['unchanged', 'empty'] : ['unchanged', 'empty', 'retire'];
}

export function choiceLabel(choice: DirChoice, dir: BrokerDir): string {
  switch (choice) {
    case 'unchanged':
      return dir.inLogDirs ? 'Keep' : 'Not used';
    case 'add':
      return 'Add';
    case 'empty':
      return 'Empty';
    case 'retire':
      return 'Retire';
    default: {
      const exhaustive: never = choice;
      return exhaustive;
    }
  }
}

/** What the choices of the form do to the log directories of a broker. */
export interface LogDirsChange {
  add: string[];
  retire: string[];
  empty: string[];
  /** log.dirs afterwards: the directories of log.dirs without the retired ones, then the added ones. */
  logDirs: string[];
  /** Bytes of the replicas that leave the retired and emptied directories. */
  dataToMoveBytes: number;
  /** One restart adds the directories, another one retires them. */
  restarts: 0 | 1 | 2;
  /** Why the change cannot be planned; undefined when it can. */
  error?: string;
}

/** Applies the choices of the form, ignoring those that a directory does not offer. */
export function logDirsChange(dirs: readonly BrokerDir[], choices: Readonly<Record<string, DirChoice>>): LogDirsChange {
  const choiceOf = (dir: BrokerDir): DirChoice => {
    const choice = choices[dir.path] ?? 'unchanged';
    return dirChoices(dir).includes(choice) ? choice : 'unchanged';
  };
  const chosen = (choice: DirChoice) => dirs.filter((d) => choiceOf(d) === choice);
  const add = chosen('add').map((d) => d.path);
  const retire = chosen('retire');
  const empty = chosen('empty');
  const current = dirs.filter((d) => d.inLogDirs);
  const change: LogDirsChange = {
    add,
    retire: retire.map((d) => d.path),
    empty: empty.map((d) => d.path),
    logDirs: [...current.filter((d) => choiceOf(d) !== 'retire').map((d) => d.path), ...add],
    dataToMoveBytes: [...retire, ...empty].reduce((sum, d) => sum + (d.dataBytes ?? 0), 0),
    restarts: add.length > 0 && retire.length > 0 ? 2 : add.length > 0 || retire.length > 0 ? 1 : 0,
  };
  if (add.length === 0 && !current.some((d) => choiceOf(d) === 'unchanged')) {
    change.error = 'At least one directory has to keep the replicas of the broker.';
  }
  return change;
}

/** Whether the change adds, empties or retires a directory. */
export function changesLogDirs(change: LogDirsChange): boolean {
  return change.add.length + change.retire.length + change.empty.length > 0;
}

/** Whether replicas of the broker move, which the throttle limits. */
export function movesReplicas(change: LogDirsChange): boolean {
  return change.retire.length + change.empty.length > 0;
}

export function restartText(change: LogDirsChange): string {
  switch (change.restarts) {
    case 0:
      return 'No restart: the replicas move while the broker runs.';
    case 1:
      return change.add.length > 0
        ? 'The broker restarts once, with the added directories.'
        : 'The broker restarts once, without the retired directories.';
    case 2:
      return 'The broker restarts twice: with the added directories, then without the retired ones.';
    default: {
      const exhaustive: never = change.restarts;
      return exhaustive;
    }
  }
}

/** The parameters of the change; an empty throttle in MiB/s leaves the default of the server. */
export function moveLogDirsParams(brokerId: number, change: LogDirsChange, throttleMiB: number | ''): MoveLogDirsParams {
  const params: MoveLogDirsParams = { brokerId };
  if (change.add.length > 0) params.addDirs = change.add;
  if (change.retire.length > 0) params.retireDirs = change.retire;
  if (change.empty.length > 0) params.emptyDirs = change.empty;
  if (throttleMiB !== '' && movesReplicas(change)) params.throttleBytesPerSec = Math.round(throttleMiB * MiB);
  return params;
}
