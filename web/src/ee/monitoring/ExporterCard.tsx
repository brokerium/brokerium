// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { Badge, Group, NumberInput, Paper, SegmentedControl, Stack, Table, Text } from '@mantine/core';
import { IconDownload, IconTrash } from '@tabler/icons-react';
import { useState } from 'react';

import { GatedButton } from '../../components/Gated';
import { usePlanner } from '../../components/operations/plannerContext';
import { ParamsModal } from '../../routes/cluster/common';
import type { ExporterBind, JmxExporter } from '../api/monitoring';
import { DEFAULT_EXPORTER_PORT, exporterSummary, installAvailability } from './exporter';

const BINDS: { value: ExporterBind; label: string }[] = [
  { value: 'all', label: 'Every address' },
  { value: 'node', label: 'Advertised address' },
];

/** The JMX exporter that Brokerium installs on the nodes it runs, with its targets for Prometheus. */
export function ExporterCard({ exporter }: { exporter: JmxExporter }) {
  const planner = usePlanner();
  const [installing, setInstalling] = useState(false);
  const [port, setPort] = useState<number>(exporter.port ?? DEFAULT_EXPORTER_PORT);
  const [bind, setBind] = useState<ExporterBind>(exporter.bind ?? 'all');
  const install = installAvailability(exporter, planner.namedAvailability('install-jmx-exporter'));
  const remove = planner.namedAvailability('remove-jmx-exporter');
  return (
    <Paper withBorder radius="md" p="sm">
      <Stack gap="xs">
        <Group justify="space-between" gap="sm">
          <Group gap="xs">
            <Text fw={600} size="sm">
              JMX exporter
            </Text>
            <Badge variant="light" color={exporter.installed ? 'green' : 'gray'}>
              {exporter.installed ? `${exporter.version} on port ${exporter.port}` : 'Not installed by Brokerium'}
            </Badge>
          </Group>
          <Group gap="xs">
            <GatedButton
              size="xs"
              variant="default"
              leftSection={<IconDownload size={14} />}
              availability={install}
              onClick={() => setInstalling(true)}
            >
              {exporter.installed ? 'Install again' : 'Install'}
            </GatedButton>
            {(exporter.installed || exporter.targets.length > 0) && (
              <GatedButton
                size="xs"
                variant="default"
                color="red"
                leftSection={<IconTrash size={14} />}
                availability={remove}
                loading={planner.pendingKey === 'remove-jmx-exporter'}
                onClick={() => void planner.planNamed('remove-jmx-exporter', {})}
              >
                Remove
              </GatedButton>
            )}
          </Group>
        </Group>
        <Text size="xs" c="dimmed">
          {exporterSummary(exporter)}
        </Text>
        {exporter.targets.length > 0 && (
          <Table verticalSpacing={4} fz="sm">
            <Table.Thead>
              <Table.Tr>
                <Table.Th>Node</Table.Th>
                <Table.Th>Role</Table.Th>
                <Table.Th>Target</Table.Th>
                <Table.Th>Version</Table.Th>
              </Table.Tr>
            </Table.Thead>
            <Table.Tbody>
              {exporter.targets.map((t) => (
                <Table.Tr key={t.nodeId}>
                  <Table.Td>{t.node}</Table.Td>
                  <Table.Td>
                    {t.role} {t.kafkaNodeId}
                  </Table.Td>
                  <Table.Td ff="monospace">{t.address}</Table.Td>
                  <Table.Td>{t.version}</Table.Td>
                </Table.Tr>
              ))}
            </Table.Tbody>
          </Table>
        )}
      </Stack>
      <ParamsModal
        opened={installing}
        onClose={() => setInstalling(false)}
        title={`Install the JMX exporter ${exporter.latest}`}
        description="Brokerium installs the exporter with the profile of the example configuration of KRaft clusters on every node it runs, then restarts the nodes one at a time behind health gates."
        planning={planner.pendingKey === 'install-jmx-exporter'}
        disabled={port < 1 || port > 65535}
        onPlan={() => planner.planNamed('install-jmx-exporter', { port, bind }, { key: 'install-jmx-exporter' })}
      >
        <NumberInput label="Port" min={1} max={65535} value={port} onChange={(v) => setPort(Number(v) || 0)} />
        <Stack gap={4}>
          <Text size="sm" fw={500}>
            Listen on
          </Text>
          <SegmentedControl data={BINDS} value={bind} onChange={(v) => setBind(v as ExporterBind)} />
        </Stack>
      </ParamsModal>
    </Paper>
  );
}
