// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { Accordion, ActionIcon, Alert, Badge, Group, Loader, Paper, Stack, Text, TextInput, Tooltip } from '@mantine/core';
import { IconAlertTriangle, IconDice5, IconInfoCircle } from '@tabler/icons-react';
import { useMemo } from 'react';
import { Link } from 'react-router';

import { errorMessage } from '../../api/errors';
import { EnterpriseBadge } from '../../components/badges';
import type { Availability } from '../../lib/capabilities';
import type { ConfigurationKey, NewClusterConfiguration, NewClusterProvider } from '../api/configuration';
import { AllKeys } from './AllKeys';
import type { ConfigurationForm, HeapForm } from './configuration';
import { type HeapField, HeapTable } from './HeapTable';
import { KeyTable } from './KeyTable';
import { KAFKA_CLUSTER_ID, randomKafkaClusterId, sectionState } from './newCluster';

const EDITABLE: Availability = { allowed: true };
const HEAPS: HeapField[] = ['brokerHeap', 'controllerHeap'];

function SectionTitle({ title, set, invalid }: { title: string; set: number; invalid: number }) {
  return (
    <Group gap="xs">
      <Text size="sm" fw={500}>
        {title}
      </Text>
      {set > 0 && (
        <Badge size="xs" variant="light">
          {set} set
        </Badge>
      )}
      {invalid > 0 && (
        <Badge size="xs" variant="light" color="red">
          {invalid} to correct
        </Badge>
      )}
    </Group>
  );
}

interface NewClusterSectionProps {
  provider: NewClusterProvider;
  /** The Kafka version of the form; null while it has none that new clusters run. */
  version: string | null;
  /** The keys and defaults of the version, the previous version's while another one loads. */
  template: NewClusterConfiguration | undefined;
  loading: boolean;
  error: unknown;
  /** The keys of the catalog and the configured keys that it does not list. */
  keys: ConfigurationKey[];
  form: ConfigurationForm;
  clusterId: string;
  /** Messages of refused values, by key, heap and kafkaClusterId. */
  errors: Record<string, string>;
  onValue: (name: string, value: string) => void;
  onHeap: (field: HeapField, heap: HeapForm) => void;
  onClusterId: (id: string) => void;
}

/**
 * The Kafka configuration and the cluster id of a cluster that Brokerium creates: the sections of
 * the Configuration tab with the defaults of the chosen release.
 */
export function NewClusterSection({
  provider,
  version,
  template,
  loading,
  error,
  keys,
  form,
  clusterId,
  errors,
  onValue,
  onHeap,
  onClusterId,
}: NewClusterSectionProps) {
  const byName = useMemo(() => new Map(keys.map((k) => [k.name, k])), [keys]);
  const line = template?.release.line ?? '';
  const table = (list: ConfigurationKey[]) => (
    <KeyTable
      keys={list}
      form={form}
      line={line}
      brokers={0}
      staticAllowed
      editable={EDITABLE}
      errors={errors}
      onChange={onValue}
      reported={false}
    />
  );
  const heaps = {
    set: [form.brokerHeap, form.controllerHeap].filter((h) => h.xms.trim() !== '' || h.xmx.trim() !== '').length,
    invalid: HEAPS.filter((field) => errors[field] !== undefined).length,
  };
  const all = sectionState(
    keys.map((k) => k.name),
    form,
    errors,
  );
  return (
    <Paper withBorder radius="md" p="md">
      <Stack gap="sm">
        <Group justify="space-between" gap="xs">
          <Group gap="xs">
            <Text fw={600}>Kafka configuration</Text>
            <EnterpriseBadge size="xs" />
            {template && <Badge variant="light">Kafka {template.release.version}</Badge>}
            {template && !template.release.exact && (
              <Badge variant="light" color="yellow">
                catalog of {template.release.line}
              </Badge>
            )}
          </Group>
          {loading && <Loader size="xs" />}
        </Group>
        <Text size="xs" c="dimmed">
          The nodes start with these values. Empty fields keep the default, shown greyed with where it comes from: the
          release, the reliability defaults of Brokerium
          {provider === 'docker' ? ' or the values of the lab of Docker clusters' : ''}. The Configuration tab of the
          cluster changes them later.
        </Text>
        <TextInput
          label="Cluster id"
          description="The id kafka-storage format writes on every node; empty for a generated one"
          placeholder="generated"
          value={clusterId}
          onChange={(e) => onClusterId(e.currentTarget.value)}
          error={errors[KAFKA_CLUSTER_ID]}
          spellCheck={false}
          maw={420}
          styles={{ input: { fontFamily: 'var(--mantine-font-family-monospace)' } }}
          rightSection={
            <Tooltip label="Generate an id" withArrow>
              <ActionIcon variant="subtle" onClick={() => onClusterId(randomKafkaClusterId())} aria-label="Generate a cluster id">
                <IconDice5 size={16} />
              </ActionIcon>
            </Tooltip>
          }
        />
        {version === null ? (
          <Text size="sm" c="dimmed">
            Choose a Kafka version for its keys and defaults.
          </Text>
        ) : !template && error ? (
          <Alert color="red" variant="light" icon={<IconAlertTriangle size={18} />}>
            Could not load the keys of Kafka {version}: {errorMessage(error)}
          </Alert>
        ) : !template ? (
          <Text size="sm" c="dimmed">
            Loading the keys of Kafka {version}…
          </Text>
        ) : (
          <>
            {template.release.note && (
              <Alert color="yellow" variant="light" icon={<IconInfoCircle size={18} />}>
                {template.release.note}
              </Alert>
            )}
            <Accordion multiple variant="contained" chevronPosition="left">
              {template.sections.map((s) => (
                <Accordion.Item key={s.id} value={s.id}>
                  <Accordion.Control>
                    <SectionTitle title={s.title} {...sectionState(s.keys, form, errors)} />
                  </Accordion.Control>
                  <Accordion.Panel>{table(s.keys.flatMap((name) => byName.get(name) ?? []))}</Accordion.Panel>
                </Accordion.Item>
              ))}
              <Accordion.Item value="heap">
                <Accordion.Control>
                  <SectionTitle title="Heap" {...heaps} />
                </Accordion.Control>
                <Accordion.Panel>
                  <HeapTable form={form} defaults={template.defaultHeaps} availability={EDITABLE} errors={errors} onChange={onHeap} />
                </Accordion.Panel>
              </Accordion.Item>
              <Accordion.Item value="all">
                <Accordion.Control>
                  <SectionTitle title="All keys" {...all} />
                </Accordion.Control>
                <Accordion.Panel>
                  <AllKeys keys={keys} line={line} form={form} table={table} />
                </Accordion.Panel>
              </Accordion.Item>
            </Accordion>
          </>
        )}
      </Stack>
    </Paper>
  );
}

/** The settings of new clusters in Enterprise builds whose license does not cover them. */
export function LockedNewClusterSettings({ reason }: { reason?: string }) {
  return (
    <Alert
      color="gray"
      variant="light"
      title={
        <Group gap="xs">
          Kafka configuration and cluster id <EnterpriseBadge size="xs" />
        </Group>
      }
    >
      <Text size="sm">
        {reason}. See <Link to="/license">License</Link> for the features of Brokerium Enterprise.
      </Text>
    </Alert>
  );
}
