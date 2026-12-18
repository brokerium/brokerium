// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { describe, expect, it } from 'vitest';

import { ApiError } from '../../api/client';
import type { Listener, Listeners, OperationPlan } from '../../api/types';
import type { NewClusterHost } from '../../lib/edition';
import {
  defaultListeners,
  describeListener,
  expiryBadge,
  initialSecurityForm,
  planListeners,
  registrationListener,
  type SecurityForm,
  secureListeners,
  securityErrors,
  securityParams,
  securityPlanError,
  securityUpload,
  withProtocol,
} from './listeners';

const CERT = '-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n';
const KEY = '-----BEGIN EC PRIVATE KEY-----\nMHcC\n-----END EC PRIVATE KEY-----\n';

const hosts: NewClusterHost[] = [
  { node: 'n1', name: 'kafka-1', role: 'combined', addresses: ['10.0.0.1', '192.168.1.1'] },
  { node: 'n2', name: 'kafka-2', role: 'broker', addresses: [] },
];

function custom(listeners: Listeners, change: Partial<SecurityForm> = {}): SecurityForm {
  return { ...initialSecurityForm('agent'), custom: true, listeners, ...change };
}

describe('defaults', () => {
  it('are the listeners of Apache Kafka, INTERNAL on Docker clusters', () => {
    expect(defaultListeners('agent')).toEqual({
      clients: [{ name: 'PLAINTEXT', port: 9092, protocol: 'PLAINTEXT' }],
      interBroker: 'PLAINTEXT',
      controller: { name: 'CONTROLLER', port: 9093, protocol: 'PLAINTEXT' },
    });
    expect(defaultListeners('docker').interBroker).toBe('INTERNAL');
  });

  it('send nothing until the form chooses listeners', () => {
    const form = initialSecurityForm('docker');
    expect(securityParams(form, [])).toEqual({});
    expect(securityUpload(form, [])).toBeUndefined();
    expect(securityErrors(form, 'docker', [])).toEqual({});
  });
});

describe('withProtocol', () => {
  const plain: Listener = { name: 'CLIENT', port: 9092, protocol: 'PLAINTEXT' };

  it('keeps what applies to the new protocol', () => {
    expect(withProtocol(plain, 'SASL_SSL', false)).toEqual({ name: 'CLIENT', port: 9092, protocol: 'SASL_SSL', mechanisms: ['SCRAM-SHA-512'] });
    const mtls = withProtocol({ ...plain, protocol: 'SSL', clientAuth: 'required' }, 'SASL_SSL', false);
    expect(mtls.clientAuth).toBe('required');
    expect(withProtocol(mtls, 'PLAINTEXT', false)).toEqual(plain);
  });

  it('offers PLAIN only and client certificates with TLS alone on the controller listener', () => {
    const controller: Listener = { name: 'CONTROLLER', port: 9093, protocol: 'PLAINTEXT' };
    expect(withProtocol(controller, 'SASL_PLAINTEXT', true).mechanisms).toEqual(['PLAIN']);
    expect(withProtocol(controller, 'SSL', true).clientAuth).toBe('required');
  });
});

describe('registrationListener', () => {
  it('prefers SASL with TLS and SCRAM over PLAIN', () => {
    const ls: Listeners = {
      clients: [
        { name: 'PLAIN', port: 9092, protocol: 'SASL_PLAINTEXT', mechanisms: ['PLAIN'] },
        { name: 'SECURE', port: 9093, protocol: 'SASL_SSL', mechanisms: ['PLAIN', 'SCRAM-SHA-256'] },
      ],
      interBroker: 'PLAIN',
      controller: { name: 'CONTROLLER', port: 9094, protocol: 'PLAINTEXT' },
    };
    expect(registrationListener(ls, true)?.name).toBe('SECURE');
  });

  it('skips listeners without authentication when another one authenticates', () => {
    expect(registrationListener(secureListeners(), true)?.name).toBe('CLIENT');
    const ls: Listeners = {
      clients: [
        { name: 'OPEN', port: 9092, protocol: 'PLAINTEXT' },
        { name: 'MTLS', port: 9094, protocol: 'SSL', clientAuth: 'required' },
      ],
      interBroker: 'OPEN',
      controller: { name: 'CONTROLLER', port: 9093, protocol: 'PLAINTEXT' },
    };
    expect(registrationListener(ls, true)?.name).toBe('MTLS');
    expect(registrationListener(ls, false)).toBeUndefined();
  });

  it('describes a listener like the plans of the server', () => {
    expect(describeListener(secureListeners().clients[0]!)).toBe('CLIENT on port 9092 (SASL_SSL SCRAM-SHA-512)');
    expect(describeListener(secureListeners().clients[1]!)).toBe('INTERNAL on port 9094 (SSL, client certificates required)');
  });
});

describe('securityErrors', () => {
  it('finds names, ports and mechanisms the server refuses', () => {
    const errors = securityErrors(
      custom({
        clients: [
          { name: 'client', port: 9092, protocol: 'SASL_SSL', mechanisms: [] },
          { name: 'EXTERNAL', port: 9092, protocol: 'PLAINTEXT' },
          { name: 'CONTROLLER', port: 80, protocol: 'PLAINTEXT' },
        ],
        interBroker: 'MISSING',
        controller: { name: 'CONTROLLER', port: 9092, protocol: 'PLAINTEXT' },
      }),
      'docker',
      [],
    );
    expect(Object.keys(errors).sort()).toEqual([
      'clients.0.mechanisms',
      'clients.0.name',
      'clients.1.name',
      'clients.1.port',
      'clients.2.name',
      'clients.2.port',
      'controller.port',
      'interBroker',
    ]);
  });

  it('checks users, passwords and uploads', () => {
    const errors = securityErrors(
      custom(secureListeners(), {
        certificates: 'nodes',
        ca: { certificatePem: CERT, keyPem: '' },
        nodeCertificates: { n1: { certificatePem: CERT, keyPem: KEY } },
        users: [
          { name: 'app', password: 'long-enough' },
          { name: 'brokerium-app', password: 'short' },
          { name: 'app', password: 'with space' },
        ],
      }),
      'agent',
      hosts,
    );
    expect(errors).toEqual({
      'users.1.name': 'Names starting with brokerium- belong to Brokerium',
      'users.1.password': '8 to 128 characters',
      'users.2.name': 'Listed twice',
      'users.2.password': 'Printable ASCII characters other than space, ", comma and \\',
      'nodes.n2.certificatePem': 'Paste its certificate in PEM',
      'nodes.n2.keyPem': 'Paste the private key in PEM',
    });
  });

  it('needs a listener Brokerium can authenticate on', () => {
    const ls: Listeners = {
      clients: [{ name: 'MTLS', port: 9092, protocol: 'SSL', clientAuth: 'required' }],
      interBroker: 'MTLS',
      controller: { name: 'CONTROLLER', port: 9093, protocol: 'PLAINTEXT' },
    };
    expect(securityErrors(custom(ls, { certificates: 'nodes', ca: { certificatePem: CERT, keyPem: '' } }), 'agent', []).general).toMatch(
      /cannot authenticate/,
    );
    expect(securityErrors(custom(ls), 'agent', []).general).toBeUndefined();
  });
});

describe('securityParams and securityUpload', () => {
  it('send the listeners, the bind addresses the agents report and the names of the users', () => {
    const form = custom(
      { ...secureListeners(), bind: { n1: '10.0.0.1', n2: '10.9.9.9', gone: '10.0.0.2' } },
      { users: [{ name: 'app', password: 'app-secret-1' }], allowEveryoneIfNoAcl: true, certificates: 'ca', ca: { certificatePem: CERT, keyPem: KEY } },
    );
    expect(securityParams(form, hosts)).toEqual({
      listeners: { ...secureListeners(), bind: { n1: '10.0.0.1' } },
      security: { certificates: 'ca', allowEveryoneIfNoAcl: true, users: ['app'] },
    });
    expect(securityUpload(form, hosts)).toEqual({
      users: [{ name: 'app', password: 'app-secret-1' }],
      ca: { certificatePem: CERT, keyPem: KEY },
    });
  });

  it('upload the certificates of every node with the CA that issued them', () => {
    const form = custom(secureListeners(), {
      certificates: 'nodes',
      ca: { certificatePem: CERT, keyPem: 'ignored' },
      nodeCertificates: { n1: { certificatePem: CERT, keyPem: KEY } },
    });
    expect(securityUpload(form, hosts.slice(0, 1))).toEqual({
      ca: { certificatePem: CERT },
      nodeCertificates: [{ node: 'n1', certificatePem: CERT, keyPem: KEY }],
    });
  });

  it('leave out what plain-text listeners do not use', () => {
    const form = custom(defaultListeners('agent'), { users: [{ name: 'app', password: 'app-secret-1' }], certificates: 'ca' });
    expect(securityParams(form, [])).toEqual({ listeners: defaultListeners('agent'), security: {} });
    expect(securityUpload(form, [])).toBeUndefined();
  });
});

describe('planListeners', () => {
  it('reads the listeners of your choice from the details of a plan', () => {
    const plan: OperationPlan = {
      summary: '',
      warnings: [],
      irreversible: false,
      details: {
        listeners: secureListeners(),
        registration: 'CLIENT on port 9092 (SASL_SSL SCRAM-SHA-512)',
        certificates: 'brokerium',
        users: ['app'],
        allowEveryoneIfNoAcl: false,
      },
    };
    expect(planListeners(plan)).toEqual({
      listeners: secureListeners(),
      registration: 'CLIENT on port 9092 (SASL_SSL SCRAM-SHA-512)',
      certificates: 'brokerium',
      users: ['app'],
      allowEveryoneIfNoAcl: false,
    });
    expect(planListeners({ ...plan, details: { kafkaClusterId: 'x' } })).toBeUndefined();
  });
});

describe('expiryBadge and securityPlanError', () => {
  it('tells how soon a certificate expires', () => {
    const now = Date.parse('2026-12-18T12:00:00Z');
    expect(expiryBadge('2027-03-18T12:00:00Z', now)).toEqual({ label: 'in 90 days', color: 'green' });
    expect(expiryBadge('2027-01-07T12:00:00Z', now)).toEqual({ label: 'in 20 days', color: 'yellow' });
    expect(expiryBadge('2026-12-19T13:00:00Z', now)).toEqual({ label: 'in 1 day', color: 'red' });
    expect(expiryBadge('2026-12-17T12:00:00Z', now)).toEqual({ label: 'expired', color: 'red' });
  });

  it('shows refused listeners and uploads in the section', () => {
    expect(securityPlanError(new ApiError(400, 'plan_failed', 'listeners.clients[0]: port 80: use 1024 to 65535'))).toMatch(/^listeners/);
    expect(securityPlanError(new ApiError(400, 'invalid_upload', 'invalid upload: users[0]: …'))).toMatch(/^invalid upload/);
    expect(securityPlanError(new ApiError(400, 'plan_failed', 'the cluster already has Kafka nodes'))).toBeUndefined();
    expect(securityPlanError(new Error('listeners'))).toBeUndefined();
  });
});
