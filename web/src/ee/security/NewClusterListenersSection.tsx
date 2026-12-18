// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import {
  ActionIcon,
  Alert,
  Button,
  Checkbox,
  Code,
  FileButton,
  Group,
  MultiSelect,
  NumberInput,
  Paper,
  PasswordInput,
  Radio,
  SegmentedControl,
  Select,
  Stack,
  Table,
  Text,
  Textarea,
  TextInput,
  Tooltip,
} from '@mantine/core';
import { IconAlertTriangle, IconPlus, IconShieldLock, IconTrash, IconUpload } from '@tabler/icons-react';
import type { ReactNode } from 'react';
import { Link } from 'react-router';

import type { Listener, ListenerClientAuth, ListenerMechanism, ListenerProtocol } from '../../api/types';
import { EnterpriseBadge } from '../../components/badges';
import { NODE_ROLE_LABELS } from '../../lib/labels';
import type { NewClusterHost } from '../../lib/edition';
import {
  ALL_ADDRESSES,
  authenticated,
  CLIENT_AUTHS,
  CONTROLLER_LISTENER,
  clientAuthOf,
  defaultListeners,
  describeListener,
  EMPTY_PEM,
  isSasl,
  isTls,
  MAX_LISTENERS,
  MECHANISMS,
  type NewClusterProvider,
  type PemForm,
  PROTOCOLS,
  registrationListener,
  type SecurityForm,
  secureListeners,
  usesTls,
  withProtocol,
} from './listeners';

const CLIENT_AUTH_LABELS: Record<ListenerClientAuth, string> = {
  none: 'Not asked',
  requested: 'Requested',
  required: 'Required',
};

const MONO = { input: { fontFamily: 'var(--mantine-font-family-monospace)' } };

type Update = (change: (form: SecurityForm) => SecurityForm) => void;

interface PemFieldProps {
  label: string;
  description?: string;
  value: string;
  error?: string;
  onChange: (value: string) => void;
}

/** A PEM text, pasted or loaded from a file. */
function PemField({ label, description, value, error, onChange }: PemFieldProps) {
  return (
    <Stack gap={4}>
      <Textarea
        label={label}
        description={description}
        value={value}
        onChange={(e) => onChange(e.currentTarget.value)}
        error={error}
        autosize
        minRows={2}
        maxRows={6}
        spellCheck={false}
        styles={{ input: { fontFamily: 'var(--mantine-font-family-monospace)', fontSize: 'var(--mantine-font-size-xs)' } }}
      />
      <FileButton onChange={(file) => void file?.text().then(onChange)} accept=".pem,.crt,.cer,.key,text/plain">
        {(props) => (
          <Button {...props} size="compact-xs" variant="subtle" leftSection={<IconUpload size={14} />} w="fit-content">
            Load {label.toLowerCase()} from a file
          </Button>
        )}
      </FileButton>
    </Stack>
  );
}

function SubTitle({ children, description }: { children: ReactNode; description?: ReactNode }) {
  return (
    <Stack gap={2}>
      <Text size="sm" fw={500}>
        {children}
      </Text>
      {description && (
        <Text size="xs" c="dimmed">
          {description}
        </Text>
      )}
    </Stack>
  );
}

interface ListenerRowProps {
  listener: Listener;
  index: number;
  errors: Record<string, string>;
  removable: boolean;
  onChange: (listener: Listener) => void;
  onRemove: () => void;
}

function ClientListenerRow({ listener: l, index, errors, removable, onChange, onRemove }: ListenerRowProps) {
  const field = `clients.${index}`;
  return (
    <Table.Tr>
      <Table.Td>
        <TextInput
          aria-label="Name"
          value={l.name}
          onChange={(e) => onChange({ ...l, name: e.currentTarget.value.toUpperCase() })}
          error={errors[`${field}.name`]}
          styles={MONO}
          size="xs"
        />
      </Table.Td>
      <Table.Td>
        <NumberInput
          aria-label="Port"
          value={l.port}
          onChange={(v) => onChange({ ...l, port: Number(v) || 0 })}
          error={errors[`${field}.port`]}
          min={1024}
          max={65535}
          hideControls
          size="xs"
          w={90}
        />
      </Table.Td>
      <Table.Td>
        <Select
          aria-label="Protocol"
          data={PROTOCOLS}
          value={l.protocol}
          onChange={(v) => v && onChange(withProtocol(l, v as ListenerProtocol, false))}
          allowDeselect={false}
          size="xs"
          w={150}
        />
      </Table.Td>
      <Table.Td>
        {isSasl(l) ? (
          <MultiSelect
            aria-label="SASL mechanisms"
            data={MECHANISMS}
            value={l.mechanisms ?? []}
            onChange={(v) => onChange({ ...l, mechanisms: v as ListenerMechanism[] })}
            error={errors[`${field}.mechanisms`]}
            size="xs"
            miw={180}
          />
        ) : (
          <Text size="xs" c="dimmed">
            —
          </Text>
        )}
      </Table.Td>
      <Table.Td>
        {isTls(l) ? (
          <Select
            aria-label="Client certificates"
            data={CLIENT_AUTHS.map((a) => ({ value: a, label: CLIENT_AUTH_LABELS[a] }))}
            value={clientAuthOf(l)}
            onChange={(v) => v && onChange({ ...l, clientAuth: v as ListenerClientAuth })}
            allowDeselect={false}
            size="xs"
            w={130}
          />
        ) : (
          <Text size="xs" c="dimmed">
            —
          </Text>
        )}
      </Table.Td>
      <Table.Td>
        <Tooltip label="Remove the listener" withArrow disabled={!removable}>
          <ActionIcon variant="subtle" color="red" onClick={onRemove} disabled={!removable} aria-label={`Remove ${l.name}`}>
            <IconTrash size={16} />
          </ActionIcon>
        </Tooltip>
      </Table.Td>
    </Table.Tr>
  );
}

function freeListenerName(taken: string[]): string {
  for (let i = 1; ; i++) {
    const name = `LISTENER_${i}`;
    if (!taken.includes(name)) return name;
  }
}

function freePort(taken: number[]): number {
  let port = 9094;
  while (taken.includes(port)) port++;
  return port;
}

interface NewClusterListenersSectionProps {
  provider: NewClusterProvider;
  /** Agent clusters: the chosen hosts. */
  hosts: NewClusterHost[];
  form: SecurityForm;
  /** Mistakes by field, see securityErrors. */
  errors: Record<string, string>;
  /** Why the server refused the listeners, the security or an upload. */
  refused?: string;
  onChange: Update;
  /** Set to edit the listeners of a running cluster for change-listeners. */
  running?: RunningCluster;
}

/** What the editor of the listeners of a running cluster knows about it. */
export interface RunningCluster {
  /** The PLAIN users whose passwords the cluster has: an empty password keeps them. */
  users: string[];
  /** The certificates of TLS listeners keep their source while the cluster has TLS listeners. */
  certificatesFixed: boolean;
}

/**
 * The listeners, ports, bind addresses, TLS and SASL of a cluster that Brokerium creates (ADR 0026),
 * in the forms that create clusters.
 */
export function NewClusterListenersSection({ provider, hosts, form, errors, refused, onChange, running }: NewClusterListenersSectionProps) {
  const ls = form.listeners;
  const tls = usesTls(ls);
  const sasl = ls.clients.some(isSasl);
  const reg = registrationListener(ls, form.certificates !== 'nodes');
  const setListeners = (change: (l: SecurityForm['listeners']) => SecurityForm['listeners']) =>
    onChange((f) => ({ ...f, listeners: change(f.listeners) }));
  const setClient = (i: number, listener: Listener) =>
    setListeners((l) => {
      const clients = l.clients.map((c, j) => (j === i ? listener : c));
      const interBroker = l.clients[i]?.name === l.interBroker ? listener.name : l.interBroker;
      return { ...l, clients, interBroker };
    });
  const removeClient = (i: number) =>
    setListeners((l) => {
      const clients = l.clients.filter((_, j) => j !== i);
      const interBroker = clients.some((c) => c.name === l.interBroker) ? l.interBroker : (clients[0]?.name ?? '');
      return { ...l, clients, interBroker };
    });
  const addClient = () =>
    setListeners((l) => ({
      ...l,
      clients: [
        ...l.clients,
        {
          name: freeListenerName(l.clients.map((c) => c.name)),
          port: freePort([...l.clients.map((c) => c.port), l.controller.port]),
          protocol: 'PLAINTEXT',
        },
      ],
    }));
  const setBind = (node: string, address: string) =>
    setListeners((l) => {
      const bind = { ...l.bind };
      if (address === ALL_ADDRESSES) delete bind[node];
      else bind[node] = address;
      return { ...l, bind };
    });
  const setNodePem = (node: string, pem: PemForm) =>
    onChange((f) => ({ ...f, nodeCertificates: { ...f.nodeCertificates, [node]: pem } }));

  return (
    <Paper withBorder radius="md" p="md">
      <Stack gap="sm">
        <Group justify="space-between" gap="xs">
          <Group gap="xs">
            <Text fw={600}>Listeners and security</Text>
            <EnterpriseBadge size="xs" />
          </Group>
          {!running && (
            <SegmentedControl
              size="xs"
              value={form.custom ? 'custom' : 'default'}
              onChange={(v) => onChange((f) => ({ ...f, custom: v === 'custom' }))}
              data={[
                { value: 'default', label: 'Apache Kafka defaults' },
                { value: 'custom', label: 'Choose' },
              ]}
            />
          )}
        </Group>
        {!form.custom ? (
          <Text size="sm" c="dimmed">
            Clients and brokers on PLAINTEXT port 9092, controllers on PLAINTEXT port 9093, bound to all addresses. Every
            client connects as User:ANONYMOUS, which is a super user.
          </Text>
        ) : (
          <>
            <Group gap="xs">
              <Button
                size="xs"
                variant="light"
                leftSection={<IconShieldLock size={14} />}
                onClick={() => setListeners((l) => ({ ...secureListeners(), bind: l.bind }))}
              >
                TLS and SCRAM
              </Button>
              <Button size="xs" variant="default" onClick={() => setListeners((l) => ({ ...defaultListeners(provider), bind: l.bind }))}>
                Apache Kafka defaults
              </Button>
            </Group>
            <SubTitle
              description={
                provider === 'docker'
                  ? 'Brokers and combined nodes listen on these ports inside their containers; they also publish the listener Brokerium connects to on localhost as EXTERNAL.'
                  : 'Brokers and combined nodes listen on these ports and advertise them on their advertised host.'
              }
            >
              Client listeners
            </SubTitle>
            <Table.ScrollContainer minWidth={720}>
              <Table verticalSpacing={4} withTableBorder>
                <Table.Thead>
                  <Table.Tr>
                    <Table.Th>Name</Table.Th>
                    <Table.Th>Port</Table.Th>
                    <Table.Th>Protocol</Table.Th>
                    <Table.Th>SASL mechanisms</Table.Th>
                    <Table.Th>Client certificates</Table.Th>
                    <Table.Th />
                  </Table.Tr>
                </Table.Thead>
                <Table.Tbody>
                  {ls.clients.map((l, i) => (
                    <ClientListenerRow
                      key={i}
                      listener={l}
                      index={i}
                      errors={errors}
                      removable={ls.clients.length > 1}
                      onChange={(next) => setClient(i, next)}
                      onRemove={() => removeClient(i)}
                    />
                  ))}
                </Table.Tbody>
              </Table>
            </Table.ScrollContainer>
            <Button
              size="xs"
              variant="subtle"
              leftSection={<IconPlus size={14} />}
              onClick={addClient}
              disabled={ls.clients.length >= MAX_LISTENERS}
              w="fit-content"
            >
              Add listener
            </Button>
            <Group grow align="flex-start">
              <Select
                label="Inter-broker listener"
                description="Brokers replicate to each other on it"
                data={ls.clients.map((c) => c.name)}
                value={ls.clients.some((c) => c.name === ls.interBroker) ? ls.interBroker : null}
                onChange={(v) => v && setListeners((l) => ({ ...l, interBroker: v }))}
                error={errors.interBroker}
                allowDeselect={false}
              />
              <NumberInput
                label="Controller port"
                description={running ? 'Another port or protocol moves the controllers to a new listener' : `Listener ${CONTROLLER_LISTENER}`}
                value={ls.controller.port}
                onChange={(v) => setListeners((l) => ({ ...l, controller: { ...l.controller, port: Number(v) || 0 } }))}
                error={errors['controller.port']}
                min={1024}
                max={65535}
                hideControls
              />
              <Select
                label="Controller protocol"
                description="PLAIN only over SASL"
                data={PROTOCOLS}
                value={ls.controller.protocol}
                onChange={(v) => v && setListeners((l) => ({ ...l, controller: withProtocol(l.controller, v as ListenerProtocol, true) }))}
                allowDeselect={false}
              />
              {ls.controller.protocol === 'SASL_SSL' && (
                <Select
                  label="Controller client certificates"
                  description="Nodes present theirs"
                  data={CLIENT_AUTHS.map((a) => ({ value: a, label: CLIENT_AUTH_LABELS[a] }))}
                  value={clientAuthOf(ls.controller)}
                  onChange={(v) => v && setListeners((l) => ({ ...l, controller: { ...l.controller, clientAuth: v as ListenerClientAuth } }))}
                  allowDeselect={false}
                />
              )}
            </Group>
            <Text size="xs" c="dimmed">
              The controller listener offers PLAIN over SASL, not SCRAM: controllers cannot check SCRAM credentials, which live
              in the metadata log they have not read yet when they connect to each other (KAFKA-15513). With TLS alone the nodes
              authenticate with their certificates there.
            </Text>

            {provider === 'agent' && hosts.length > 0 && (
              <>
                <SubTitle description="The listeners of a node bind to all its addresses or to one that its agent reports; they advertise its advertised host either way.">
                  Bind addresses
                </SubTitle>
                <Table verticalSpacing={4} withTableBorder>
                  <Table.Tbody>
                    {hosts.map((h) => (
                      <Table.Tr key={h.node}>
                        <Table.Td>
                          <Text size="sm">{h.name}</Text>
                          <Text size="xs" c="dimmed">
                            {NODE_ROLE_LABELS[h.role]}
                          </Text>
                        </Table.Td>
                        <Table.Td>
                          <Select
                            aria-label={`Bind address of ${h.name}`}
                            data={[
                              { value: ALL_ADDRESSES, label: `${ALL_ADDRESSES} (all addresses)` },
                              ...h.addresses.map((a) => ({ value: a, label: a })),
                            ]}
                            value={ls.bind?.[h.node] && h.addresses.includes(ls.bind[h.node] ?? '') ? ls.bind[h.node] : ALL_ADDRESSES}
                            onChange={(v) => v && setBind(h.node, v)}
                            disabled={h.addresses.length === 0}
                            description={h.addresses.length === 0 ? 'Its agent reports no addresses; agents from 0.5.0 do' : undefined}
                            allowDeselect={false}
                            size="xs"
                            styles={MONO}
                          />
                        </Table.Td>
                      </Table.Tr>
                    ))}
                  </Table.Tbody>
                </Table>
              </>
            )}

            {tls && running?.certificatesFixed && (
              <Text size="sm">
                The certificates of the TLS listeners keep coming from{' '}
                {form.certificates === 'brokerium' ? 'the Kafka CA of Brokerium' : form.certificates === 'ca' ? 'your CA' : 'your uploads'}; new
                listeners get them from there.
              </Text>
            )}
            {tls && !running?.certificatesFixed && (
              <>
                <Radio.Group
                  label="Certificates"
                  description="Every node gets a certificate with its advertised host, its host name and the addresses of its host"
                  value={form.certificates}
                  onChange={(v) => onChange((f) => ({ ...f, certificates: v as SecurityForm['certificates'] }))}
                >
                  <Stack gap="xs" mt="xs">
                    <Radio
                      value="brokerium"
                      label="The Kafka CA of Brokerium"
                      description="Brokerium issues them and renews them 30 days before they expire, without restarting the nodes"
                    />
                    <Radio value="ca" label="Your CA" description="Brokerium issues and renews them with the CA certificate and key you upload" />
                    {provider === 'agent' && (
                      <Radio
                        value="nodes"
                        label="Certificates of your own"
                        description="You upload a certificate and key for every node and replace them before they expire"
                      />
                    )}
                  </Stack>
                </Radio.Group>
                {form.certificates === 'ca' && (
                  <Group grow align="flex-start">
                    <PemField
                      label="CA certificate"
                      value={form.ca.certificatePem}
                      error={errors['ca.certificatePem']}
                      onChange={(v) => onChange((f) => ({ ...f, ca: { ...f.ca, certificatePem: v } }))}
                    />
                    <PemField
                      label="CA key"
                      description="Kept sealed in the database"
                      value={form.ca.keyPem}
                      error={errors['ca.keyPem']}
                      onChange={(v) => onChange((f) => ({ ...f, ca: { ...f.ca, keyPem: v } }))}
                    />
                  </Group>
                )}
                {form.certificates === 'nodes' && (
                  <Stack gap="sm">
                    <PemField
                      label="CA certificates"
                      description="The CAs that issued the certificates of the nodes; the listeners trust them"
                      value={form.ca.certificatePem}
                      error={errors['ca.certificatePem']}
                      onChange={(v) => onChange((f) => ({ ...f, ca: { ...f.ca, certificatePem: v } }))}
                    />
                    {hosts.map((h) => {
                      const pem = form.nodeCertificates[h.node] ?? EMPTY_PEM;
                      return (
                        <Group key={h.node} grow align="flex-start">
                          <PemField
                            label={`Certificate of ${h.name}`}
                            value={pem.certificatePem}
                            error={errors[`nodes.${h.node}.certificatePem`]}
                            onChange={(v) => setNodePem(h.node, { ...pem, certificatePem: v })}
                          />
                          <PemField
                            label={`Key of ${h.name}`}
                            value={pem.keyPem}
                            error={errors[`nodes.${h.node}.keyPem`]}
                            onChange={(v) => setNodePem(h.node, { ...pem, keyPem: v })}
                          />
                        </Group>
                      );
                    })}
                  </Stack>
                )}
              </>
            )}

            {sasl && (
              <>
                {running ? (
                  <SubTitle description="Users that PLAIN checks besides brokerium-admin and brokerium-broker, in the JAAS configuration of the listeners: the nodes restart with them. An empty password keeps the current one. SCRAM users are in SCRAM users.">
                    PLAIN users
                  </SubTitle>
                ) : (
                  <SubTitle description="SASL users the cluster starts with besides brokerium-admin and brokerium-broker: SCRAM users for the SCRAM mechanisms of the client listeners, created when the storage is formatted, and PLAIN users in the JAAS configuration of the listeners. Grant them ACLs afterwards.">
                    Users
                  </SubTitle>
                )}
                {form.users.map((u, i) => (
                  <Group key={i} align="flex-start" gap="xs">
                    <TextInput
                      aria-label="User name"
                      placeholder="name"
                      value={u.name}
                      onChange={(e) => {
                        const name = e.currentTarget.value;
                        onChange((f) => ({ ...f, users: f.users.map((x, j) => (j === i ? { ...x, name } : x)) }));
                      }}
                      error={errors[`users.${i}.name`]}
                      size="xs"
                      w={220}
                    />
                    <PasswordInput
                      aria-label={`Password of ${u.name || 'the user'}`}
                      placeholder={running?.users.includes(u.name) ? 'unchanged' : 'password'}
                      value={u.password}
                      onChange={(e) => {
                        const password = e.currentTarget.value;
                        onChange((f) => ({ ...f, users: f.users.map((x, j) => (j === i ? { ...x, password } : x)) }));
                      }}
                      error={errors[`users.${i}.password`]}
                      autoComplete="new-password"
                      size="xs"
                      w={260}
                    />
                    <ActionIcon
                      variant="subtle"
                      color="red"
                      mt={4}
                      onClick={() => onChange((f) => ({ ...f, users: f.users.filter((_, j) => j !== i) }))}
                      aria-label={`Remove ${u.name || 'the user'}`}
                    >
                      <IconTrash size={16} />
                    </ActionIcon>
                  </Group>
                ))}
                {errors.users && (
                  <Text size="xs" c="red">
                    {errors.users}
                  </Text>
                )}
                <Button
                  size="xs"
                  variant="subtle"
                  leftSection={<IconPlus size={14} />}
                  onClick={() => onChange((f) => ({ ...f, users: [...f.users, { name: '', password: '' }] }))}
                  w="fit-content"
                >
                  Add user
                </Button>
              </>
            )}

            {authenticated(ls) && (
              <Checkbox
                label="Let every authenticated client reach resources without ACLs"
                description="Keeps allow.everyone.if.no.acl.found=true. Otherwise only Brokerium, the brokers and clients with ACLs reach them."
                checked={form.allowEveryoneIfNoAcl}
                onChange={(e) => {
                  const allowEveryoneIfNoAcl = e.currentTarget.checked;
                  onChange((f) => ({ ...f, allowEveryoneIfNoAcl }));
                }}
              />
            )}

            {reg && (
              <Text size="sm">
                Brokerium connects on <Code>{describeListener(reg)}</Code>
                {isSasl(reg) ? ' as brokerium-admin' : ''}
                {isTls(reg) ? ' and trusts the CA of the cluster' : ''}. Clients download the CA certificate from the Security
                tab of the cluster.
              </Text>
            )}
            {errors.general && (
              <Alert color="red" variant="light" icon={<IconAlertTriangle size={18} />}>
                {errors.general}
              </Alert>
            )}
          </>
        )}
        {refused && (
          <Alert color="red" variant="light" icon={<IconAlertTriangle size={18} />} title="The server refused the listeners">
            {refused}
          </Alert>
        )}
      </Stack>
    </Paper>
  );
}

/** The listeners of new clusters in Enterprise builds whose license does not cover them. */
export function LockedListenersSettings({ reason }: { reason?: string }) {
  return (
    <Alert
      color="gray"
      variant="light"
      title={
        <Group gap="xs">
          Listeners, TLS and SASL <EnterpriseBadge size="xs" />
        </Group>
      }
    >
      <Text size="sm">
        {reason}. The cluster listens on PLAINTEXT ports 9092 and 9093. See <Link to="/license">License</Link> for the
        features of Brokerium Enterprise.
      </Text>
    </Alert>
  );
}
