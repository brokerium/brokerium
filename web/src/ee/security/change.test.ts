// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { describe, expect, it } from 'vitest';

import type { Listeners, OperationPlan } from '../../api/types';
import type { ClusterSecurityView } from '../api/security';
import { changeErrors, changeForm, changeParams, changeUpload, controllerName, defaultListeners, planChange } from './listeners';

function viewOf(listeners: Listeners, users: string[] = []): ClusterSecurityView {
  return {
    custom: true,
    listeners,
    security: { users },
    registration: { listener: listeners.clients[0]?.name ?? '', bootstrapServers: [], protocol: 'PLAINTEXT' },
    ca: null,
    certificates: [],
    uploadedUsers: users,
    pendingUsers: [],
  };
}

const saslPlain: Listeners = {
  clients: [{ name: 'CLIENT', port: 9094, protocol: 'SASL_PLAINTEXT', mechanisms: ['PLAIN'] }],
  interBroker: 'CLIENT',
  controller: { name: 'CONTROLLER', port: 9093, protocol: 'PLAINTEXT' },
};

describe('the editor of a running cluster', () => {
  it('starts from the listeners, without those an interrupted change removes and with its new controller listener', () => {
    const ls: Listeners = {
      ...defaultListeners('docker'),
      clients: [
        { name: 'INTERNAL', port: 9092, protocol: 'PLAINTEXT' },
        { name: 'CLIENT', port: 9094, protocol: 'SASL_SSL', mechanisms: ['SCRAM-SHA-512'] },
      ],
      transition: { phase: 'add', leaving: ['INTERNAL'], controller: { name: 'CONTROLLER_SSL', port: 9096, protocol: 'SSL', clientAuth: 'required' } },
    };
    const form = changeForm(viewOf(ls, ['alice']));
    expect(form.custom).toBe(true);
    expect(form.listeners.clients.map((l) => l.name)).toEqual(['CLIENT']);
    expect(form.listeners.interBroker).toBe('CLIENT');
    expect(form.listeners.controller.name).toBe('CONTROLLER_SSL');
    expect(form.users).toEqual([{ name: 'alice', password: '' }]);
  });

  it('names a moved controller listener anew and keeps the name of one that stays', () => {
    expect(controllerName(saslPlain.controller, saslPlain)).toBe('CONTROLLER');
    expect(controllerName({ name: 'CONTROLLER', port: 9096, protocol: 'SSL', clientAuth: 'required' }, saslPlain)).toBe('CONTROLLER_SSL');
    const moved = { ...saslPlain, controller: { name: 'CONTROLLER_SSL', port: 9096, protocol: 'SSL' as const, clientAuth: 'required' as const } };
    expect(controllerName({ name: 'x', port: 9093, protocol: 'PLAINTEXT' }, moved)).toBe('CONTROLLER');
  });

  it('keeps the passwords of PLAIN users left empty and uploads new ones', () => {
    const view = viewOf(saslPlain, ['alice']);
    const form = { ...changeForm(view), users: [{ name: 'alice', password: '' }, { name: 'bob', password: 'bob-secret-1' }] };
    expect(changeErrors(form, view, 'docker', [])).toEqual({});
    expect(changeUpload(form, view, [])).toEqual({ users: [{ name: 'bob', password: 'bob-secret-1' }] });
    expect(changeParams(form, view, []).security.users).toEqual(['alice', 'bob']);
    const missing = { ...form, users: [{ name: 'carol', password: '' }] };
    expect(changeErrors(missing, view, 'docker', [])['users.0.password']).toBeDefined();
  });

  it('asks for a new name when a listener changes its port or protocol', () => {
    const view = viewOf(saslPlain);
    const form = changeForm(view);
    const moved = { ...form, listeners: { ...form.listeners, clients: [{ ...saslPlain.clients[0]!, port: 9095 }] } };
    expect(changeErrors(moved, view, 'docker', [])['clients.0.name']).toMatch(/new name/);
  });

  it('reads the phases of a plan', () => {
    const plan = {
      summary: '',
      warnings: [],
      details: {
        phases: [
          { phase: 'add', title: 'add CLIENT next to the current listeners', restart: ['c1', 'b1'] },
          { phase: 'remove', title: 'remove INTERNAL', restart: [] },
        ],
        registration: 'CLIENT on port 9094 (SASL_SSL SCRAM-SHA-512)',
        leaving: ['INTERNAL'],
        users: { added: ['bob'] },
        listeners: saslPlain,
      },
    } as unknown as OperationPlan;
    const planned = planChange(plan);
    expect(planned.phases).toEqual([
      { phase: 'add', title: 'add CLIENT next to the current listeners', restart: ['c1', 'b1'] },
      { phase: 'remove', title: 'remove INTERNAL', restart: [] },
    ]);
    expect(planned.leaving).toEqual(['INTERNAL']);
    expect(planned.users).toEqual({ added: ['bob'], changed: [], removed: [] });
    expect(planned.listeners?.interBroker).toBe('CLIENT');
  });
});
