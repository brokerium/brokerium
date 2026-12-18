// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { isApiError } from '../../api/errors';
import type {
  CertificateSource,
  Listener,
  ListenerClientAuth,
  ListenerMechanism,
  ListenerProtocol,
  Listeners,
  ListenerSecurity,
  OperationPlan,
} from '../../api/types';
import type { NewClusterHost, NewClusterParams, NewClusterShape } from '../../lib/edition';
import type { ClusterSecurityView, SecurityUpload } from '../api/security';

export type NewClusterProvider = NewClusterShape['provider'];

export const PROTOCOLS: ListenerProtocol[] = ['PLAINTEXT', 'SSL', 'SASL_PLAINTEXT', 'SASL_SSL'];
export const MECHANISMS: ListenerMechanism[] = ['PLAIN', 'SCRAM-SHA-256', 'SCRAM-SHA-512'];
export const CLIENT_AUTHS: ListenerClientAuth[] = ['none', 'requested', 'required'];
export const CONTROLLER_LISTENER = 'CONTROLLER';
/** The listener that the nodes of Docker clusters publish on localhost. */
export const EXTERNAL_LISTENER = 'EXTERNAL';
export const MAX_LISTENERS = 8;
/** The bind address of nodes without one of their own. */
export const ALL_ADDRESSES = '0.0.0.0';

const MIN_PORT = 1024;
const MAX_PORT = 65535;
const LISTENER_NAME = /^[A-Z][A-Z0-9_]{0,31}$/;
const USER_NAME = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/;
const MIN_PASSWORD = 8;
const MAX_PASSWORD = 128;
const PEM_CERTIFICATE = /-----BEGIN CERTIFICATE-----/;
const PEM_KEY = /-----BEGIN [A-Z ]*PRIVATE KEY-----/;

export const isTls = (l: Listener): boolean => l.protocol === 'SSL' || l.protocol === 'SASL_SSL';
export const isSasl = (l: Listener): boolean => l.protocol === 'SASL_PLAINTEXT' || l.protocol === 'SASL_SSL';
export const clientAuthOf = (l: Listener): ListenerClientAuth => (isTls(l) ? (l.clientAuth ?? 'none') : 'none');

/** Whether every client of a listener has a principal of its own. */
export const authenticatesClients = (l: Listener): boolean => isSasl(l) || clientAuthOf(l) === 'required';

export const usesTls = (ls: Listeners): boolean => isTls(ls.controller) || ls.clients.some(isTls);

/** Whether a client listener authenticates its clients, which turns on authorization. */
export const authenticated = (ls: Listeners): boolean => ls.clients.some(authenticatesClients);

/** The SASL mechanism that clients with a choice use on a listener: the strongest one. */
export function mechanismOf(l: Listener): ListenerMechanism | undefined {
  return (['SCRAM-SHA-512', 'SCRAM-SHA-256', 'PLAIN'] as const).find((m) => l.mechanisms?.includes(m));
}

/** The listeners of Apache Kafka: PLAINTEXT on 9092 for clients and brokers and on 9093 for controllers. */
export function defaultListeners(provider: NewClusterProvider): Listeners {
  const name = provider === 'docker' ? 'INTERNAL' : 'PLAINTEXT';
  return {
    clients: [{ name, port: 9092, protocol: 'PLAINTEXT' }],
    interBroker: name,
    controller: { name: CONTROLLER_LISTENER, port: 9093, protocol: 'PLAINTEXT' },
  };
}

/** Clients on SASL_SSL with SCRAM-SHA-512; the nodes authenticate to each other with their certificates. */
export function secureListeners(): Listeners {
  return {
    clients: [
      { name: 'CLIENT', port: 9092, protocol: 'SASL_SSL', mechanisms: ['SCRAM-SHA-512'] },
      { name: 'INTERNAL', port: 9094, protocol: 'SSL', clientAuth: 'required' },
    ],
    interBroker: 'INTERNAL',
    controller: { name: CONTROLLER_LISTENER, port: 9093, protocol: 'SSL', clientAuth: 'required' },
  };
}

/**
 * A listener with another protocol, keeping what still applies. The controller listener offers PLAIN
 * only over SASL (KAFKA-15513) and requires client certificates with TLS alone.
 */
export function withProtocol(l: Listener, protocol: ListenerProtocol, controller: boolean): Listener {
  const next: Listener = { name: l.name, port: l.port, protocol };
  if (isSasl(next)) next.mechanisms = controller ? ['PLAIN'] : l.mechanisms?.length ? l.mechanisms : ['SCRAM-SHA-512'];
  if (isTls(next)) {
    const auth = controller && protocol === 'SSL' ? 'required' : clientAuthOf(l);
    if (auth !== 'none') next.clientAuth = auth;
  }
  return next;
}

/** Orders the listeners Brokerium can connect to as the server does; 0 for those it cannot use. */
function registrationRank(l: Listener, canIssue: boolean, anyAuthenticates: boolean): number {
  if (clientAuthOf(l) === 'required' && !canIssue) return 0;
  const scram = isSasl(l) && mechanismOf(l) !== 'PLAIN' ? 1 : 0;
  if (isSasl(l) && isTls(l)) return 7 + scram;
  if (isTls(l) && clientAuthOf(l) !== 'none' && canIssue) return 6;
  if (isSasl(l)) return 4 + scram;
  if (anyAuthenticates) return 0;
  return isTls(l) ? 3 : 2;
}

/**
 * The client listener that the connection of the new cluster in Brokerium moves to; undefined when
 * Brokerium can authenticate on none. canIssue: Brokerium issues the certificates, so it gets a
 * client certificate.
 */
export function registrationListener(ls: Listeners, canIssue: boolean): Listener | undefined {
  const anyAuthenticates = authenticated(ls);
  let best: Listener | undefined;
  let bestRank = 0;
  for (const l of ls.clients) {
    const rank = registrationRank(l, canIssue, anyAuthenticates);
    if (rank > bestRank) [best, bestRank] = [l, rank];
  }
  return best;
}

/** A listener with its port, protocol and mechanisms, as plans describe it. */
export function describeListener(l: Listener): string {
  const parts = [l.protocol, ...(isSasl(l) ? (l.mechanisms ?? []) : [])];
  const auth = clientAuthOf(l);
  return `${l.name} on port ${l.port} (${parts.join(' ')}${auth !== 'none' ? `, client certificates ${auth}` : ''})`;
}

export interface PemForm {
  certificatePem: string;
  keyPem: string;
}

export interface UserForm {
  name: string;
  password: string;
}

/** The listeners and security of a new cluster in its creation form. */
export interface SecurityForm {
  /** False keeps the listeners of Apache Kafka, and the form sends nothing. */
  custom: boolean;
  listeners: Listeners;
  certificates: CertificateSource;
  allowEveryoneIfNoAcl: boolean;
  users: UserForm[];
  /** certificates ca: the CA with its key; nodes: the CA certificates that issued the certificates of the nodes. */
  ca: PemForm;
  /** certificates nodes: the certificate and key of each node, by agent node id. */
  nodeCertificates: Record<string, PemForm>;
}

export const EMPTY_PEM: PemForm = { certificatePem: '', keyPem: '' };

export function initialSecurityForm(provider: NewClusterProvider): SecurityForm {
  return {
    custom: false,
    listeners: defaultListeners(provider),
    certificates: 'brokerium',
    allowEveryoneIfNoAcl: false,
    users: [],
    ca: EMPTY_PEM,
    nodeCertificates: {},
  };
}

const hasSaslClients = (ls: Listeners): boolean => ls.clients.some(isSasl);

function portError(port: number): string | undefined {
  if (!Number.isInteger(port) || port < MIN_PORT || port > MAX_PORT) return `${MIN_PORT} to ${MAX_PORT}`;
  return undefined;
}

function passwordError(password: string): string | undefined {
  if (password.length < MIN_PASSWORD || password.length > MAX_PASSWORD) return `${MIN_PASSWORD} to ${MAX_PASSWORD} characters`;
  if ([...password].some((c) => c <= ' ' || c > '~' || c === '"' || c === ',' || c === '\\')) {
    return 'Printable ASCII characters other than space, ", comma and \\';
  }
  return undefined;
}

function pemErrors(errors: Record<string, string>, field: string, pem: PemForm, key: boolean, what: string) {
  if (!PEM_CERTIFICATE.test(pem.certificatePem)) errors[`${field}.certificatePem`] = `Paste ${what} in PEM`;
  if (key && !PEM_KEY.test(pem.keyPem)) errors[`${field}.keyPem`] = 'Paste the private key in PEM';
}

/**
 * Mistakes in the listeners and security of a new cluster that the server would refuse, by field:
 * clients.<i>.name, clients.<i>.port, clients.<i>.mechanisms, interBroker, controller.port,
 * users.<i>.name, users.<i>.password, users, ca.*, nodes.<node>.* and general.
 */
export function securityErrors(form: SecurityForm, provider: NewClusterProvider, hosts: NewClusterHost[]): Record<string, string> {
  const errors: Record<string, string> = {};
  if (!form.custom) return errors;
  const ls = form.listeners;
  const names = new Set<string>();
  const ports = new Set<number>();
  ls.clients.forEach((l, i) => {
    const field = `clients.${i}`;
    if (!LISTENER_NAME.test(l.name)) errors[`${field}.name`] = 'Capital letters, digits and _, starting with a letter';
    else if (l.name === CONTROLLER_LISTENER) errors[`${field}.name`] = 'The name of the controller listener';
    else if (provider === 'docker' && l.name === EXTERNAL_LISTENER) {
      errors[`${field}.name`] = 'The listener that Docker nodes publish on localhost';
    } else if (names.has(l.name)) errors[`${field}.name`] = 'Another listener has this name';
    names.add(l.name);
    const port = portError(l.port) ?? (ports.has(l.port) ? 'Another listener has this port' : undefined);
    if (port) errors[`${field}.port`] = port;
    ports.add(l.port);
    if (isSasl(l) && !l.mechanisms?.length) errors[`${field}.mechanisms`] = 'Choose a SASL mechanism';
  });
  const controllerPort = portError(ls.controller.port) ?? (ports.has(ls.controller.port) ? 'A client listener has this port' : undefined);
  if (controllerPort) errors['controller.port'] = controllerPort;
  if (!ls.clients.some((l) => l.name === ls.interBroker)) errors.interBroker = 'Choose one of the client listeners';

  if (form.users.length > 0 && !hasSaslClients(ls)) errors.users = 'Users authenticate with SASL: give a client listener SASL';
  const users = new Set<string>();
  form.users.forEach((u, i) => {
    if (!USER_NAME.test(u.name)) errors[`users.${i}.name`] = 'Letters, digits, ., _ and -, starting with a letter or a digit';
    else if (u.name.startsWith('brokerium-')) errors[`users.${i}.name`] = 'Names starting with brokerium- belong to Brokerium';
    else if (users.has(u.name)) errors[`users.${i}.name`] = 'Listed twice';
    users.add(u.name);
    const password = passwordError(u.password);
    if (password) errors[`users.${i}.password`] = password;
  });

  if (usesTls(ls)) {
    if (form.certificates === 'ca') pemErrors(errors, 'ca', form.ca, true, 'the certificate of the CA');
    if (form.certificates === 'nodes') {
      pemErrors(errors, 'ca', form.ca, false, 'the CA certificates that issued the certificates of the nodes');
      for (const h of hosts) pemErrors(errors, `nodes.${h.node}`, form.nodeCertificates[h.node] ?? EMPTY_PEM, true, 'its certificate');
    }
  }
  if (authenticated(ls) && !registrationListener(ls, form.certificates !== 'nodes')) {
    errors.general =
      'Brokerium cannot authenticate on any client listener: add a SASL listener, or let a CA issue the certificates so that Brokerium gets a client certificate';
  }
  return errors;
}

function cleanListener(l: Listener): Listener {
  const auth = clientAuthOf(l);
  return {
    name: l.name,
    port: l.port,
    protocol: l.protocol,
    ...(isSasl(l) ? { mechanisms: l.mechanisms ?? [] } : {}),
    ...(auth !== 'none' ? { clientAuth: auth } : {}),
  };
}

/** The listeners and security of bootstrap-cluster; none while the form keeps the listeners of Apache Kafka. */
export function securityParams(form: SecurityForm, hosts: NewClusterHost[]): NewClusterParams {
  if (!form.custom) return {};
  const ls = form.listeners;
  const bind: Record<string, string> = {};
  for (const h of hosts) {
    const address = ls.bind?.[h.node];
    if (address && h.addresses.includes(address)) bind[h.node] = address;
  }
  const listeners: Listeners = {
    clients: ls.clients.map(cleanListener),
    interBroker: ls.interBroker,
    controller: cleanListener({ ...ls.controller, name: CONTROLLER_LISTENER }),
    ...(Object.keys(bind).length > 0 ? { bind } : {}),
  };
  const security: ListenerSecurity = {};
  if (usesTls(ls) && form.certificates !== 'brokerium') security.certificates = form.certificates;
  if (authenticated(ls) && form.allowEveryoneIfNoAcl) security.allowEveryoneIfNoAcl = true;
  if (hasSaslClients(ls) && form.users.length > 0) security.users = form.users.map((u) => u.name);
  return { listeners, security };
}

/** What the server has to keep before the cluster is planned: passwords, a CA, certificates of nodes. */
export function securityUpload(form: SecurityForm, hosts: NewClusterHost[]): SecurityUpload | undefined {
  if (!form.custom) return undefined;
  const ls = form.listeners;
  const upload: SecurityUpload = {};
  if (hasSaslClients(ls) && form.users.length > 0) upload.users = form.users.map(({ name, password }) => ({ name, password }));
  if (usesTls(ls) && form.certificates === 'ca') upload.ca = { certificatePem: form.ca.certificatePem, keyPem: form.ca.keyPem };
  if (usesTls(ls) && form.certificates === 'nodes') {
    upload.ca = { certificatePem: form.ca.certificatePem };
    upload.nodeCertificates = hosts.map((h) => ({ node: h.node, ...(form.nodeCertificates[h.node] ?? EMPTY_PEM) }));
  }
  return Object.keys(upload).length > 0 ? upload : undefined;
}

/** What a plan of bootstrap-cluster tells about listeners of your choice. */
export interface PlannedListeners {
  listeners: Listeners;
  /** The listener Brokerium connects to, as describeListener names it. */
  registration?: string;
  certificates?: CertificateSource;
  users: string[];
  allowEveryoneIfNoAcl?: boolean;
}

const isListener = (v: unknown): v is Listener => {
  if (typeof v !== 'object' || v === null) return false;
  const { name, port, protocol } = v as Record<string, unknown>;
  return typeof name === 'string' && typeof port === 'number' && typeof protocol === 'string';
};

const isCertificateSource = (v: unknown): v is CertificateSource => v === 'brokerium' || v === 'ca' || v === 'nodes';

/** The listeners of your choice in the details of a plan of bootstrap-cluster; undefined for those of Apache Kafka. */
export function planListeners(plan: OperationPlan): PlannedListeners | undefined {
  const details = plan.details ?? {};
  const raw = details.listeners;
  if (typeof raw !== 'object' || raw === null) return undefined;
  const { clients, interBroker, controller, bind } = raw as Record<string, unknown>;
  if (!Array.isArray(clients) || !clients.every(isListener) || !isListener(controller) || typeof interBroker !== 'string') {
    return undefined;
  }
  const binds =
    typeof bind === 'object' && bind !== null
      ? Object.fromEntries(Object.entries(bind).filter((e): e is [string, string] => typeof e[1] === 'string'))
      : {};
  return {
    listeners: { clients, interBroker, controller, ...(Object.keys(binds).length > 0 ? { bind: binds } : {}) },
    registration: typeof details.registration === 'string' ? details.registration : undefined,
    certificates: isCertificateSource(details.certificates) ? details.certificates : undefined,
    users: Array.isArray(details.users) ? details.users.filter((u): u is string => typeof u === 'string') : [],
    allowEveryoneIfNoAcl: typeof details.allowEveryoneIfNoAcl === 'boolean' ? details.allowEveryoneIfNoAcl : undefined,
  };
}

const DAY = 86_400_000;

/** When a certificate expires, as a badge whose color tells how soon. */
export function expiryBadge(notAfter: string, now: number = Date.now()): { label: string; color: string } {
  const days = Math.floor((Date.parse(notAfter) - now) / DAY);
  if (days < 0) return { label: 'expired', color: 'red' };
  const label = days === 0 ? 'today' : days === 1 ? 'in 1 day' : `in ${days} days`;
  return { label, color: days < 7 ? 'red' : days < 30 ? 'yellow' : 'green' };
}

/** The message of a refused upload or of a plan that refused the listeners or the security; undefined for other errors. */
export function securityPlanError(err: unknown): string | undefined {
  if (!isApiError(err)) return undefined;
  if (err.code === 'invalid_upload' || /^(listeners|security)\b/.test(err.message)) return err.message;
  return undefined;
}

/** A placeholder for the password of a PLAIN user that keeps the one the cluster has. */
const KEPT_PASSWORD = 'kept-password';

/**
 * The editor of the listeners of a running cluster (change-listeners) starts from its listeners;
 * after an interrupted change, without the listeners that the change removes and with the new
 * controller listener. The PLAIN users keep their passwords while the editor leaves them empty.
 */
export function changeForm(view: ClusterSecurityView): SecurityForm {
  const ls = view.listeners;
  const t = ls.transition;
  const leaving = new Set(t?.leaving ?? []);
  const clients = ls.clients.filter((l) => !leaving.has(l.name));
  return {
    custom: true,
    listeners: {
      clients,
      interBroker: clients.some((l) => l.name === ls.interBroker) ? ls.interBroker : (clients[0]?.name ?? ''),
      controller: t?.phase === 'add' && t.controller ? t.controller : ls.controller,
      ...(ls.bind ? { bind: { ...ls.bind } } : {}),
    },
    certificates: view.security.certificates ?? 'brokerium',
    allowEveryoneIfNoAcl: view.security.allowEveryoneIfNoAcl ?? false,
    users: (view.security.users ?? []).map((name) => ({ name, password: '' })),
    ca: EMPTY_PEM,
    nodeCertificates: {},
  };
}

const sameController = (a: Listener, b: Listener): boolean =>
  a.port === b.port && a.protocol === b.protocol && clientAuthOf(a) === clientAuthOf(b) && (a.mechanisms ?? []).join() === (b.mechanisms ?? []).join();

/**
 * The name of the controller listener that a running cluster moves to: the current one while it
 * stays, else a free one, since the controllers listen on both until the nodes have switched.
 */
export function controllerName(next: Listener, ls: Listeners): string {
  const second = ls.transition?.controller;
  if (sameController(next, ls.controller)) return ls.controller.name;
  if (second && sameController(next, second)) return second.name;
  const taken = new Set([ls.controller.name, second?.name, ...ls.clients.map((c) => c.name)]);
  const base = `${CONTROLLER_LISTENER}_${next.protocol}`;
  const candidates = [CONTROLLER_LISTENER, base, ...[2, 3, 4, 5, 6, 7, 8, 9].map((n) => `${base}_${n}`)];
  return candidates.find((c) => !taken.has(c)) ?? base;
}

/** Mistakes in the editor of a running cluster: those of new clusters, and kept listeners that change their port or protocol. */
export function changeErrors(form: SecurityForm, view: ClusterSecurityView, provider: NewClusterProvider, hosts: NewClusterHost[]): Record<string, string> {
  const kept = new Set(view.security.users ?? []);
  const users = form.users.map((u) => (kept.has(u.name) && u.password === '' ? { ...u, password: KEPT_PASSWORD } : u));
  const errors = securityErrors({ ...form, users }, provider, hosts);
  if (usesTls(view.listeners)) {
    for (const key of Object.keys(errors)) if (key.startsWith('ca.') || key.startsWith('nodes.')) delete errors[key];
  }
  const current = new Map(view.listeners.clients.map((l) => [l.name, l]));
  form.listeners.clients.forEach((l, i) => {
    const c = current.get(l.name);
    if (c && (c.port !== l.port || c.protocol !== l.protocol)) {
      errors[`clients.${i}.name`] ??= 'A new port or protocol needs a new name: the current listener stays until its clients have moved';
    }
  });
  return errors;
}

/** The parameters of change-listeners: the listeners and security that the cluster moves to. */
export function changeParams(form: SecurityForm, view: ClusterSecurityView, hosts: NewClusterHost[]): { listeners: Listeners; security: ListenerSecurity } {
  const { listeners = form.listeners, security = {} } = securityParams(form, hosts);
  return {
    listeners: { ...listeners, controller: { ...listeners.controller, name: controllerName(form.listeners.controller, view.listeners) } },
    security: { ...security, users: form.users.map((u) => u.name) },
  };
}

/** What change-listeners needs uploaded first: new passwords of PLAIN users, and the CA or certificates of a first TLS listener. */
export function changeUpload(form: SecurityForm, view: ClusterSecurityView, hosts: NewClusterHost[]): SecurityUpload | undefined {
  const upload: SecurityUpload = {};
  const users = form.users.filter((u) => u.password !== '');
  if (users.length > 0) upload.users = users.map(({ name, password }) => ({ name, password }));
  if (!usesTls(view.listeners)) {
    const first = securityUpload({ ...form, users: [] }, hosts);
    if (first?.ca) upload.ca = first.ca;
    if (first?.nodeCertificates) upload.nodeCertificates = first.nodeCertificates;
  }
  return Object.keys(upload).length > 0 ? upload : undefined;
}

/** A phase of change-listeners in the details of its plan. */
export interface PlannedPhase {
  phase: string;
  title: string;
  restart: string[];
}

/** What a plan of change-listeners tells: its phases, the listeners Brokerium connects to and the PLAIN users that change. */
export interface PlannedChange {
  phases: PlannedPhase[];
  listeners?: Listeners;
  registration?: string;
  leaving: string[];
  users: { added: string[]; changed: string[]; removed: string[] };
}

const strings = (v: unknown): string[] => (Array.isArray(v) ? v.filter((x): x is string => typeof x === 'string') : []);

export function planChange(plan: OperationPlan): PlannedChange {
  const details = plan.details ?? {};
  const phases = Array.isArray(details.phases)
    ? details.phases.flatMap((p: unknown): PlannedPhase[] => {
        if (typeof p !== 'object' || p === null) return [];
        const { phase, title, restart } = p as Record<string, unknown>;
        return typeof phase === 'string' && typeof title === 'string' ? [{ phase, title, restart: strings(restart) }] : [];
      })
    : [];
  const users = (typeof details.users === 'object' && details.users !== null ? details.users : {}) as Record<string, unknown>;
  return {
    phases,
    listeners: planListeners(plan)?.listeners,
    registration: typeof details.registration === 'string' ? details.registration : undefined,
    leaving: strings(details.leaving),
    users: { added: strings(users.added), changed: strings(users.changed), removed: strings(users.removed) },
  };
}
