// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { Badge, Group, Stack, Switch, Table, Tabs, Text, Title } from '@mantine/core';
import { IconLock } from '@tabler/icons-react';
import { useState } from 'react';

import type { OperationPlan } from '../../api/types';
import { type TakeoverRow, changeColor, changeLabel, changedCount, planNodeDiffs, visibleRows } from './takeover';

function DiffTable({ rows, first }: { rows: TakeoverRow[]; first: string }) {
  if (rows.length === 0) {
    return (
      <Text size="sm" c="dimmed">
        Nothing changes.
      </Text>
    );
  }
  return (
    <Table.ScrollContainer minWidth={720}>
      <Table striped withTableBorder verticalSpacing={4}>
        <Table.Thead>
          <Table.Tr>
            <Table.Th>{first}</Table.Th>
            <Table.Th>Operator&apos;s node</Table.Th>
            <Table.Th>Taken over</Table.Th>
            <Table.Th>Change</Table.Th>
          </Table.Tr>
        </Table.Thead>
        <Table.Tbody>
          {rows.map((r) => (
            <Table.Tr key={r.key}>
              <Table.Td>
                <Group gap={4} wrap="nowrap">
                  {r.secret && <IconLock size={14} aria-label="secret" />}
                  <Text size="sm" ff="monospace">
                    {r.key}
                  </Text>
                </Group>
              </Table.Td>
              <Table.Td maw={260}>
                <Text size="sm" ff="monospace" c="dimmed" style={{ wordBreak: 'break-all' }}>
                  {r.from}
                </Text>
              </Table.Td>
              <Table.Td maw={260}>
                <Text size="sm" ff="monospace" fw={r.change === 'kept' ? undefined : 600} style={{ wordBreak: 'break-all' }}>
                  {r.to}
                </Text>
              </Table.Td>
              <Table.Td>
                <Stack gap={2}>
                  <Badge size="xs" variant="light" color={changeColor(r.change)}>
                    {changeLabel(r.change)}
                  </Badge>
                  {r.note && (
                    <Text size="xs" c="dimmed">
                      {r.note}
                    </Text>
                  )}
                </Stack>
              </Table.Td>
            </Table.Tr>
          ))}
        </Table.Tbody>
      </Table>
    </Table.ScrollContainer>
  );
}

/** The plan of takeover-nodes: for every node its server.properties and how Kafka runs, before and after. */
export function TakeoverPlanView({ plan }: { plan: OperationPlan }) {
  const diffs = planNodeDiffs(plan);
  const [all, setAll] = useState(false);
  const [tab, setTab] = useState<string | null>(diffs[0]?.node ?? null);
  if (diffs.length === 0) return null;
  return (
    <Stack gap="xs">
      <Group justify="space-between">
        <Title order={5}>Nodes in the order they are taken over</Title>
        <Switch size="sm" label="Show unchanged keys" checked={all} onChange={(e) => setAll(e.currentTarget.checked)} />
      </Group>
      <Tabs value={tab} onChange={setTab}>
        <Tabs.List>
          {diffs.map((d) => (
            <Tabs.Tab key={d.node} value={d.node} rightSection={<Badge size="xs">{changedCount(d.properties)}</Badge>}>
              {d.name}
            </Tabs.Tab>
          ))}
        </Tabs.List>
        {diffs.map((d) => (
          <Tabs.Panel key={d.node} value={d.node} pt="xs">
            <Stack gap="xs">
              <Text size="sm">
                {d.role} {d.nodeId}: {d.configPath} under {d.unit === 'brokerium-kafka.service' ? 'brokerium-kafka.service already' : d.unit},
                Kafka {d.version}. Secrets stay sealed and are never shown.
              </Text>
              <DiffTable rows={visibleRows(d.process, all)} first="Process" />
              <DiffTable rows={visibleRows(d.properties, all)} first="server.properties" />
            </Stack>
          </Tabs.Panel>
        ))}
      </Tabs>
    </Stack>
  );
}
