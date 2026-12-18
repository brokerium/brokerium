// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { Badge, Code, Group, Stack, Table, Text, Title } from '@mantine/core';

import type { OperationPlan } from '../../api/types';
import { planChange } from './listeners';
import { ListenersTable } from './ListenersTable';

/** The phases of a plan of change-listeners and the listeners the cluster ends with. */
export function ChangeListenersPlanView({ plan }: { plan: OperationPlan }) {
  const { phases, listeners, registration, leaving, users } = planChange(plan);
  const registered = listeners?.clients.find((l) => registration?.startsWith(`${l.name} `))?.name;
  const changes = [
    ['New', users.added],
    ['New passwords', users.changed],
    ['Removed', users.removed],
  ] as const;
  return (
    <Stack gap="xs">
      <Title order={5}>Phases</Title>
      <Table verticalSpacing={4} withTableBorder>
        <Table.Thead>
          <Table.Tr>
            <Table.Th>Phase</Table.Th>
            <Table.Th>What changes</Table.Th>
            <Table.Th>Restarts</Table.Th>
          </Table.Tr>
        </Table.Thead>
        <Table.Tbody>
          {phases.map((p, i) => (
            <Table.Tr key={`${p.phase}-${i}`}>
              <Table.Td>
                <Badge size="sm" variant="light">
                  {i + 1}. {p.phase}
                </Badge>
              </Table.Td>
              <Table.Td>
                <Text size="sm">{p.title}</Text>
              </Table.Td>
              <Table.Td>
                <Text size="sm">{p.restart.length > 0 ? p.restart.join(', ') : 'none'}</Text>
              </Table.Td>
            </Table.Tr>
          ))}
        </Table.Tbody>
      </Table>
      {leaving.length > 0 && (
        <Text size="sm">
          Clients outside Brokerium move to the new listeners before the last phase removes <Code>{leaving.join(', ')}</Code>.
        </Text>
      )}
      {listeners && (
        <>
          <Title order={5}>Listeners after the change</Title>
          <ListenersTable listeners={listeners} registration={registered} />
        </>
      )}
      {registration && (
        <Text size="sm">
          Brokerium connects on <Code>{registration}</Code>.
        </Text>
      )}
      {changes.some(([, names]) => names.length > 0) && (
        <Group gap="xs">
          <Text size="sm">PLAIN users:</Text>
          {changes.map(([label, names]) =>
            names.length > 0 ? (
              <Text key={label} size="sm">
                {label} <Code>{names.join(', ')}</Code>
              </Text>
            ) : null,
          )}
        </Group>
      )}
    </Stack>
  );
}
