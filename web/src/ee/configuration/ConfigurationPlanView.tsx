// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { Badge, Stack, Table, Text, Title } from '@mantine/core';

import type { OperationPlan } from '../../api/types';
import { changeKeyLabel, changeKindColor, changeKindLabel, planChanges, planRestarts } from './configuration';

/** The changes of a plan of apply-configuration: what each key has now and gets, and how. */
export function ConfigurationPlanView({ plan }: { plan: OperationPlan }) {
  const changes = planChanges(plan);
  const restarts = planRestarts(plan);
  if (changes.length === 0 && restarts.length === 0) return null;
  return (
    <Stack gap="xs">
      <Title order={5}>Changes ({changes.length})</Title>
      <Table.ScrollContainer minWidth={640}>
        <Table striped withTableBorder verticalSpacing={6}>
          <Table.Thead>
            <Table.Tr>
              <Table.Th>Key</Table.Th>
              <Table.Th>For</Table.Th>
              <Table.Th>Now</Table.Th>
              <Table.Th>After</Table.Th>
              <Table.Th>How</Table.Th>
            </Table.Tr>
          </Table.Thead>
          <Table.Tbody>
            {changes.map((c) => (
              <Table.Tr key={`${c.key}-${c.broker ?? 'cluster'}`}>
                <Table.Td>
                  <Text size="sm" ff="monospace">
                    {changeKeyLabel(c.key)}
                  </Text>
                </Table.Td>
                <Table.Td>
                  <Text size="sm">{c.broker === undefined ? 'cluster' : `broker ${c.broker}`}</Text>
                </Table.Td>
                <Table.Td maw={240}>
                  <Text size="sm" ff="monospace" c="dimmed" style={{ wordBreak: 'break-all' }}>
                    {c.from}
                  </Text>
                </Table.Td>
                <Table.Td maw={240}>
                  <Text size="sm" ff="monospace" fw={600} style={{ wordBreak: 'break-all' }}>
                    {c.to}
                  </Text>
                </Table.Td>
                <Table.Td>
                  <Stack gap={2}>
                    <Badge size="xs" variant="light" color={changeKindColor(c.kind)}>
                      {changeKindLabel(c.kind)}
                    </Badge>
                    {c.note && (
                      <Text size="xs" c="dimmed">
                        {c.note}
                      </Text>
                    )}
                  </Stack>
                </Table.Td>
              </Table.Tr>
            ))}
          </Table.Tbody>
        </Table>
      </Table.ScrollContainer>
      {restarts.length > 0 && (
        <Text size="sm">
          Restarts {restarts.length} node(s) one at a time behind health gates: {restarts.join(', ')}
        </Text>
      )}
    </Stack>
  );
}
