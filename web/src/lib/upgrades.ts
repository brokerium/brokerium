// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

import type { KafkaDefect, ReleaseSource, UpgradeReport, UpgradeTarget } from '../api/types';
import { compareKafkaVersions, parseKafkaVersion } from './kafkaVersion';
import { formatDateTime } from './format';

function newestFirst(a: UpgradeTarget, b: UpgradeTarget): number {
  const va = parseKafkaVersion(a.version);
  const vb = parseKafkaVersion(b.version);
  return va && vb ? compareKafkaVersions(vb, va) : 0;
}

function lineOf(version: string): string {
  return version.split('.').slice(0, 2).join('.');
}

export interface TargetGroup {
  group: string;
  items: { value: string; label: string }[];
}

/** The targets that the cluster can be upgraded to, newest first, grouped by release line for a Select. */
export function targetOptions(report: UpgradeReport | undefined): TargetGroup[] {
  const groups: TargetGroup[] = [];
  for (const t of (report?.targets ?? []).filter((t) => t.allowed).sort(newestFirst)) {
    const group = `Kafka ${lineOf(t.version)}`;
    const label = t.latest ? `${t.version} (latest of ${lineOf(t.version)})` : t.version;
    const last = groups.at(-1);
    if (last?.group === group) last.items.push({ value: t.version, label });
    else groups.push({ group, items: [{ value: t.version, label }] });
  }
  return groups;
}

/** The target that the form proposes: the newest one the cluster can be upgraded to. */
export function proposedTarget(report: UpgradeReport | undefined): string {
  return targetOptions(report)[0]?.items[0]?.value ?? '';
}

export interface BlockedTargets {
  /** The releases not offered, such as "4.0.0 to 4.4.0". */
  range: string;
  /** The problems of the newest of them. */
  newest: UpgradeTarget;
}

/** The releases newer than every offered target that the cluster cannot be upgraded to yet. */
export function blockedTargets(report: UpgradeReport | undefined): BlockedTargets | undefined {
  const sorted = [...(report?.targets ?? [])].sort(newestFirst);
  const offered = sorted.findIndex((t) => t.allowed);
  const blocked = offered < 0 ? sorted : sorted.slice(0, offered);
  const [newest] = blocked;
  if (!newest) return undefined;
  const oldest = blocked[blocked.length - 1];
  const range = oldest.version === newest.version ? newest.version : `${oldest.version} to ${newest.version}`;
  return { range, newest };
}

/** The known defects of each release that the nodes run. */
export function defectsByVersion(report: UpgradeReport | undefined): Map<string, KafkaDefect[]> {
  const out = new Map<string, KafkaDefect[]>();
  for (const d of report?.current.defects ?? []) {
    for (const v of d.versions) out.set(v, [...(out.get(v) ?? []), d]);
  }
  return out;
}

/** One line about a defect: what goes wrong, the setting that exposes a cluster and the releases that fix it. */
export function defectText(d: KafkaDefect): string {
  const setting = d.setting ? ` (brokers with ${d.setting})` : '';
  const fixed = d.fixedIn.length > 0 ? ` Fixed in ${d.fixedIn.join(', ')}.` : ' No release fixes it yet.';
  return `${d.summary}${setting}.${fixed}`;
}

/** Where the release list comes from, for the note below the form. */
export function releaseSourceText(releases: ReleaseSource): string {
  const at = releases.fetchedAt ? ` as of ${formatDateTime(releases.fetchedAt)}` : '';
  let text: string;
  switch (releases.source) {
    case 'mirror':
      text = `Releases from the mirror ${releases.url ?? ''}${at}.`;
      break;
    case 'archive':
      text = `Releases from the Apache archive${at}.`;
      break;
    case 'builtin':
      text = 'Releases from the list built into this version of Brokerium.';
      break;
    default: {
      const exhaustive: never = releases.source;
      return exhaustive;
    }
  }
  return releases.error ? `${text} ${releases.error}` : text;
}
