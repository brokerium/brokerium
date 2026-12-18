// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { Alert, Badge, Button, Group, Paper, SegmentedControl, Stack, Table, Text, TextInput, Title } from '@mantine/core';
import { IconAlertTriangle, IconArrowBackUp, IconDeviceFloppy, IconInfoCircle, IconRefresh } from '@tabler/icons-react';
import { useMemo, useState } from 'react';
import { Link } from 'react-router';

import { errorMessage, isApiError } from '../../api/errors';
import { EnterpriseBadge } from '../../components/badges';
import { GatedButton } from '../../components/Gated';
import { usePlanner } from '../../components/operations/plannerContext';
import { PageLoader, QueryError } from '../../components/QueryState';
import { RelativeTime } from '../../components/RelativeTime';
import { useFeature } from '../../hooks/useFeature';
import { usePermissions } from '../../hooks/usePermissions';
import { type Availability, capabilityAvailability, withRole } from '../../lib/capabilities';
import { useClusterContext } from '../../routes/cluster/clusterContext';
import { Section } from '../../routes/cluster/common';
import {
  type ConfigurationKey,
  type ConfigurationView,
  useConfiguration,
  useRefreshConfiguration,
  useSaveConfiguration,
} from '../api/configuration';
import { CONFIGURATION } from '../features';
import { AllKeys } from './AllKeys';
import { BrokerValuesModal } from './BrokerValuesModal';
import {
  changedKeys,
  type ConfigurationForm,
  desiredFromForm,
  formErrors,
  formFromDesired,
  type HeapForm,
  type LoggingForm,
  problemsByField,
  problemsOf,
  sentence,
  without,
} from './configuration';
import { type HeapField, HeapTable } from './HeapTable';
import { KeyTable } from './KeyTable';

type Mode = 'sections' | 'all';

const MODES: { value: Mode; label: string }[] = [
  { value: 'sections', label: 'Sections' },
  { value: 'all', label: 'All keys' },
];

/** The Kafka configuration of the cluster (ADR 0025): sections of keys, the heap, paths and listeners. */
export default function ConfigurationTab() {
  const { clusterId } = useClusterContext();
  const { availability } = useFeature(CONFIGURATION);
  if (!availability.allowed) {
    return (
      <Alert title={<Group gap="xs">Configuration <EnterpriseBadge size="xs" /></Group>}>
        <Text size="sm">
          {availability.reason}. See <Link to="/license">License</Link> for the features of Brokerium Enterprise.
        </Text>
      </Alert>
    );
  }
  return <ConfigurationLoader clusterId={clusterId} />;
}

function ConfigurationLoader({ clusterId }: { clusterId: string }) {
  const query = useConfiguration(clusterId);
  if (query.isPending) return <PageLoader label="Loading the configuration" />;
  if (!query.data) {
    return <QueryError error={query.error} title="Could not load the configuration" onRetry={() => void query.refetch()} />;
  }
  return <ConfigurationEditor key={query.data.revision} clusterId={clusterId} view={query.data} />;
}

interface EditorProps {
  clusterId: string;
  view: ConfigurationView;
}

function ConfigurationEditor({ clusterId, view }: EditorProps) {
  const { caps } = useClusterContext();
  const { user } = usePermissions();
  const planner = usePlanner();
  const save = useSaveConfiguration(clusterId);
  const refresh = useRefreshConfiguration(clusterId);
  const [form, setForm] = useState<ConfigurationForm>(() => formFromDesired(view.desired));
  const [mode, setMode] = useState<Mode>('sections');
  const [serverProblems, setServerProblems] = useState<Record<string, string>>({});
  const [saveError, setSaveError] = useState<string | null>(null);
  const [brokerKey, setBrokerKey] = useState<ConfigurationKey | null>(null);

  const keys = useMemo(() => new Map(view.keys.map((k) => [k.name, k])), [view.keys]);
  const desired = desiredFromForm(form);
  const changes = changedKeys(view.desired, desired);
  const clientErrors = formErrors(form, keys);
  const errors = { ...serverProblems, ...clientErrors };
  const editable = withRole(capabilityAvailability(caps, 'manageConfigs'), user?.role);
  const saveAvailability: Availability = !editable.allowed
    ? editable
    : Object.keys(clientErrors).length > 0
      ? { allowed: false, reason: 'Correct the values marked in red first' }
      : { allowed: true };
  const brokers = view.brokers.length;

  const setValue = (name: string, value: string) => {
    setForm((f) => ({ ...f, cluster: { ...f.cluster, [name]: value } }));
    setServerProblems((p) => without(p, name));
  };
  const setBrokerValues = (name: string, values: Record<string, string>) => {
    setForm((f) => {
      const next = { ...f.brokers };
      for (const b of view.brokers) {
        const id = String(b.id);
        next[id] = { ...(next[id] ?? {}), [name]: values[id] ?? '' };
      }
      return { ...f, brokers: next };
    });
    setServerProblems((p) => Object.fromEntries(Object.entries(p).filter(([field]) => !field.startsWith(`${name}@`))));
  };
  const setHeap = (field: HeapField, heap: HeapForm) => {
    setForm((f) => ({ ...f, [field]: heap }));
    setServerProblems((p) => without(p, field));
  };
  const setLogging = (logging: LoggingForm) => {
    setForm((f) => ({ ...f, logging }));
    setServerProblems((p) => without(p, 'logging'));
  };

  const submit = () => {
    setSaveError(null);
    save.mutate(
      { ...desired, revision: view.revision },
      {
        onSuccess: (res) => {
          setServerProblems({});
          if (res.operation) planner.review(res.operation);
        },
        onError: (err) => {
          setSaveError(errorMessage(err));
          if (isApiError(err)) setServerProblems(problemsByField(problemsOf(err.body)));
        },
      },
    );
  };

  const table = (list: ConfigurationKey[], perBroker: boolean) => (
    <KeyTable
      keys={list}
      form={form}
      line={view.release.line}
      brokers={brokers}
      staticAllowed={view.static.allowed}
      staticReason={view.static.reason}
      editable={editable}
      errors={errors}
      onChange={setValue}
      onBrokerValues={perBroker ? setBrokerKey : undefined}
    />
  );

  return (
    <Stack gap="md">
      <Paper withBorder radius="md" p="md">
        <Group justify="space-between" align="flex-start" gap="sm">
          <Stack gap={4}>
            <Group gap="xs">
              <Title order={4}>Kafka configuration</Title>
              <Badge variant="light">Kafka {view.release.version}</Badge>
              {!view.release.exact && (
                <Badge variant="light" color="yellow">
                  catalog of {view.release.line}
                </Badge>
              )}
            </Group>
            <Text size="sm" c="dimmed">
              Empty fields keep the default of the release, shown greyed. Saving opens the plan: dynamic keys change
              without a restart, static keys and the heap with a rolling restart behind health gates.
            </Text>
            <Text size="xs" c="dimmed">
              {view.revision === 0 ? (
                'The configuration has not been changed in Brokerium yet.'
              ) : (
                <>
                  Revision {view.revision}
                  {view.updatedBy ? `, saved by ${view.updatedBy}` : ''}
                  {view.updatedAt && (
                    <>
                      {' '}
                      <RelativeTime value={view.updatedAt} size="xs" c="dimmed" />
                    </>
                  )}
                </>
              )}
            </Text>
          </Stack>
          <Group gap="xs">
            <Button
              variant="default"
              leftSection={<IconRefresh size={16} />}
              loading={refresh.isPending}
              onClick={() => refresh.mutate()}
            >
              Read the brokers again
            </Button>
            <Button
              variant="default"
              leftSection={<IconArrowBackUp size={16} />}
              disabled={changes.length === 0}
              onClick={() => {
                setForm(formFromDesired(view.desired));
                setServerProblems({});
                setSaveError(null);
              }}
            >
              Reset
            </Button>
            <GatedButton
              availability={saveAvailability}
              leftSection={<IconDeviceFloppy size={16} />}
              loading={save.isPending}
              onClick={submit}
            >
              {changes.length === 0 ? 'Review plan' : 'Save and review plan'}
            </GatedButton>
          </Group>
        </Group>
        {changes.length > 0 && (
          <Text size="xs" mt="xs">
            Changed: {changes.join(', ')}
          </Text>
        )}
      </Paper>

      {view.release.note && (
        <Alert color="yellow" variant="light" icon={<IconInfoCircle size={18} />}>
          {view.release.note}
        </Alert>
      )}
      {!view.static.allowed && (
        <Alert color="gray" variant="light" icon={<IconInfoCircle size={18} />} title="Static keys and the heap cannot change">
          {sentence(view.static.reason ?? '')}
        </Alert>
      )}
      {saveError && (
        <Alert
          color="red"
          variant="light"
          icon={<IconAlertTriangle size={18} />}
          title="The configuration was not planned"
          withCloseButton
          onClose={() => setSaveError(null)}
        >
          {saveError}
        </Alert>
      )}

      <SegmentedControl value={mode} onChange={(v) => setMode(v as Mode)} data={MODES} w={260} />

      {mode === 'sections' ? (
        <>
          {view.sections.map((s) => (
            <Section key={s.id} title={s.title}>
              {table(
                s.keys.flatMap((name) => keys.get(name) ?? []),
                false,
              )}
            </Section>
          ))}
          <HeapSection view={view} form={form} editable={editable} errors={errors} onChange={setHeap} />
          <LoggingSection view={view} form={form} editable={editable} errors={errors} onChange={setLogging} />
          <PathsSection view={view} />
          <ListenersSection view={view} />
        </>
      ) : (
        <AllKeys keys={view.keys} line={view.release.line} form={form} table={table} />
      )}

      {brokerKey && (
        <BrokerValuesModal
          catalogKey={brokerKey}
          view={view}
          values={Object.fromEntries(
            Object.entries(form.brokers).flatMap(([id, values]) => (values[brokerKey.name] ? [[id, values[brokerKey.name]]] : [])),
          )}
          clusterValue={form.cluster[brokerKey.name] ?? ''}
          onSave={(values) => setBrokerValues(brokerKey.name, values)}
          onClose={() => setBrokerKey(null)}
        />
      )}
    </Stack>
  );
}

interface HeapSectionProps {
  view: ConfigurationView;
  form: ConfigurationForm;
  editable: Availability;
  errors: Record<string, string>;
  onChange: (field: HeapField, heap: HeapForm) => void;
}

function HeapSection({ view, form, editable, errors, onChange }: HeapSectionProps) {
  const availability: Availability = !editable.allowed
    ? editable
    : { allowed: view.static.allowed, reason: view.static.reason };
  return (
    <Section
      title="Heap"
      description="The -Xms and -Xmx of the Kafka processes on the nodes Brokerium runs. A change restarts the nodes of the role one at a time."
    >
      <HeapTable
        form={form}
        defaults={view.defaultHeaps}
        availability={availability}
        errors={errors}
        onChange={onChange}
      />
    </Section>
  );
}

interface LoggingSectionProps {
  view: ConfigurationView;
  form: ConfigurationForm;
  editable: Availability;
  errors: Record<string, string>;
  onChange: (logging: LoggingForm) => void;
}

/** The limits of the Kafka application logs and what the agent of every node applies. */
function LoggingSection({ view, form, editable, errors, onChange }: LoggingSectionProps) {
  const disabled = !editable.allowed || !view.static.allowed;
  const reason = disabled ? (editable.allowed ? view.static.reason : editable.reason) : undefined;
  const nodes = view.paths.filter((p) => p.node);
  const fields: { field: keyof LoggingForm; label: string; fallback: number }[] = [
    { field: 'maxAgeDays', label: 'Days to keep rolled files', fallback: view.defaultLogging.maxAgeDays },
    { field: 'maxFiles', label: 'Rolled files to keep of each log', fallback: view.defaultLogging.maxFiles },
  ];
  return (
    <Section
      title="Kafka logs"
      description="The rolled files of server.log, controller.log, state-change.log and the other Kafka logs on the nodes Brokerium runs. A change restarts the nodes on Kafka 4 one at a time, because log4j2 reads the limits when Kafka starts; the agents of nodes on Kafka 3 delete the rolled files themselves and apply it without a restart."
    >
      <Stack gap="xs">
        <Group align="flex-start">
          {fields.map((f) => (
            <TextInput
              key={f.field}
              size="xs"
              w={220}
              label={f.label}
              inputMode="numeric"
              value={form.logging[f.field]}
              placeholder={String(f.fallback)}
              description={`default ${f.fallback}`}
              disabled={disabled}
              title={reason}
              onChange={(e) => onChange({ ...form.logging, [f.field]: e.currentTarget.value })}
            />
          ))}
        </Group>
        {errors.logging && (
          <Text size="xs" c="red">
            {errors.logging}
          </Text>
        )}
        {nodes.length > 0 && (
          <Table verticalSpacing={4} maw={560}>
            <Table.Thead>
              <Table.Tr>
                <Table.Th>Node</Table.Th>
                <Table.Th>Applied by its agent</Table.Th>
              </Table.Tr>
            </Table.Thead>
            <Table.Tbody>
              {nodes.map((p) => (
                <Table.Tr key={p.nodeId}>
                  <Table.Td>{p.node}</Table.Td>
                  <Table.Td>
                    <Text size="sm" c={p.logging ? undefined : 'dimmed'}>
                      {p.logging
                        ? `${p.logging.maxAgeDays} days, ${p.logging.maxFiles} rolled files of each log`
                        : 'the logging configuration of the Kafka release'}
                    </Text>
                  </Table.Td>
                </Table.Tr>
              ))}
            </Table.Tbody>
          </Table>
        )}
      </Stack>
    </Section>
  );
}

function PathsSection({ view }: { view: ConfigurationView }) {
  return (
    <Section
      title="Paths"
      description="Read-only for now: Brokerium renders log.dirs from the data directory the agent of each node reports, and Kafka keeps the metadata log in the first one."
    >
      {view.paths.length === 0 ? (
        <Text size="sm" c="dimmed">
          No node reports its paths yet.
        </Text>
      ) : (
        <Table.ScrollContainer minWidth={720}>
          <Table striped verticalSpacing={6}>
            <Table.Thead>
              <Table.Tr>
                <Table.Th>Node id</Table.Th>
                <Table.Th>Node</Table.Th>
                <Table.Th>Role</Table.Th>
                <Table.Th>Data directory</Table.Th>
                <Table.Th>log.dirs</Table.Th>
                <Table.Th>metadata.log.dir</Table.Th>
              </Table.Tr>
            </Table.Thead>
            <Table.Tbody>
              {view.paths.map((p) => (
                <Table.Tr key={p.nodeId}>
                  <Table.Td>{p.nodeId}</Table.Td>
                  <Table.Td>{p.node ?? '—'}</Table.Td>
                  <Table.Td>{p.role ?? '—'}</Table.Td>
                  {[p.dataDir, p.logDirs, p.metadataLogDir].map((dir, i) => (
                    <Table.Td key={i}>
                      <Text size="sm" ff="monospace">
                        {dir || '—'}
                      </Text>
                    </Table.Td>
                  ))}
                </Table.Tr>
              ))}
            </Table.Tbody>
          </Table>
        </Table.ScrollContainer>
      )}
    </Section>
  );
}

function ListenersSection({ view }: { view: ConfigurationView }) {
  return (
    <Section title="Listeners" description="Read-only for now: the listeners the brokers report, which Brokerium renders on the nodes it runs.">
      {view.listeners.length === 0 ? (
        <Text size="sm" c="dimmed">
          No broker reports its listeners yet.
        </Text>
      ) : (
        <Table.ScrollContainer minWidth={900}>
          <Table striped verticalSpacing={6}>
            <Table.Thead>
              <Table.Tr>
                <Table.Th>Broker</Table.Th>
                <Table.Th>listeners</Table.Th>
                <Table.Th>advertised.listeners</Table.Th>
                <Table.Th>listener.security.protocol.map</Table.Th>
                <Table.Th>inter.broker.listener.name</Table.Th>
              </Table.Tr>
            </Table.Thead>
            <Table.Tbody>
              {view.listeners.map((l) => (
                <Table.Tr key={l.broker}>
                  <Table.Td>{l.broker}</Table.Td>
                  {[l.listeners, l.advertisedListeners, l.protocolMap, l.interBrokerListener].map((value, i) => (
                    <Table.Td key={i}>
                      <Text size="sm" ff="monospace" style={{ wordBreak: 'break-all' }}>
                        {value || '—'}
                      </Text>
                    </Table.Td>
                  ))}
                </Table.Tr>
              ))}
            </Table.Tbody>
          </Table>
        </Table.ScrollContainer>
      )}
    </Section>
  );
}
