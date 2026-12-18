// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import type { HintKind, UpgradeHint } from '../api/upgradeHints';

/** The kind of a hint as a label. */
export function hintLabel(kind: HintKind): string {
  switch (kind) {
    case 'patch':
      return 'Latest patch';
    case 'line':
      return 'Later line';
    default: {
      const exhaustive: never = kind;
      return exhaustive;
    }
  }
}

/** The key of the planning request of a hint, so that only its button shows the loading state. */
export function hintPlanKey(hint: UpgradeHint): string {
  return `upgrade-hint-${hint.version}`;
}

/** The step a hint takes in the list: the first one that the cluster can take is next. */
export function nextHint(hints: UpgradeHint[]): number {
  return hints.findIndex((h) => !h.blocked);
}
