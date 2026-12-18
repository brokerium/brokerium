// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { describe, expect, it } from 'vitest';

import type { UpgradeHint } from '../api/upgradeHints';
import { hintLabel, hintPlanKey, nextHint } from './hints';

function hint(version: string, blocked: boolean): UpgradeHint {
  return { kind: version.startsWith('4.4') ? 'line' : 'patch', version, why: ['why'], blocked, todo: [], warnings: [] };
}

describe('hints', () => {
  it('labels the kinds of hints', () => {
    expect(hintLabel('patch')).toBe('Latest patch');
    expect(hintLabel('line')).toBe('Later line');
  });

  it('plans each hint with its own key', () => {
    expect(hintPlanKey(hint('4.3.2', false))).toBe('upgrade-hint-4.3.2');
  });

  it('marks the first hint that the cluster can take as the next one', () => {
    expect(nextHint([hint('4.3.2', false), hint('4.4.0', false)])).toBe(0);
    expect(nextHint([hint('3.9.2', true), hint('4.4.0', false)])).toBe(1);
    expect(nextHint([hint('4.4.0', true)])).toBe(-1);
    expect(nextHint([])).toBe(-1);
  });
});
