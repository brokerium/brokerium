// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { Code, Group, Stack, Table, Text, Title } from '@mantine/core';

import type { OperationPlan } from '../../api/types';
import { changeKeyLabel } from './configuration';
import { planKafkaClusterId, planStartConfiguration, startValues } from './newCluster';

/** The cluster id and the Kafka configuration that a plan of bootstrap-cluster starts the nodes with. */
export function NewClusterPlanView({ plan }: { plan: OperationPlan }) {
  const id = planKafkaClusterId(plan);
  const cfg = planStartConfiguration(plan);
  const values = cfg ? startValues(cfg) : [];
  if (!id && values.length === 0) return null;
  return (
    <Stack gap="xs">
      {id && (
        <Group gap="xs">
          <Text size="sm">Cluster id</Text>
          <Code>{id}</Code>
        </Group>
      )}
      {values.length > 0 && (
        <>
          <Title order={5}>Kafka configuration ({values.length})</Title>
          <Text size="sm" c="dimmed">
            The nodes start with these values; every other key keeps its default.
          </Text>
          <Table.ScrollContainer minWidth={520}>
            <Table striped withTableBorder verticalSpacing={6}>
              <Table.Thead>
                <Table.Tr>
                  <Table.Th>Key</Table.Th>
                  <Table.Th>For</Table.Th>
                  <Table.Th>Value</Table.Th>
                </Table.Tr>
              </Table.Thead>
              <Table.Tbody>
                {values.map((v) => (
                  <Table.Tr key={`${v.scope}-${v.key}`}>
                    <Table.Td>
                      <Text size="sm" ff="monospace">
                        {changeKeyLabel(v.key)}
                      </Text>
                    </Table.Td>
                    <Table.Td>
                      <Text size="sm">{v.scope}</Text>
                    </Table.Td>
                    <Table.Td>
                      <Text size="sm" ff="monospace" fw={600} style={{ wordBreak: 'break-all' }}>
                        {v.value}
                      </Text>
                    </Table.Td>
                  </Table.Tr>
                ))}
              </Table.Tbody>
            </Table>
          </Table.ScrollContainer>
        </>
      )}
    </Stack>
  );
}
