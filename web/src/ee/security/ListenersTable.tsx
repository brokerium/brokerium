// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { Table, Text } from '@mantine/core';

import type { Listener, Listeners } from '../../api/types';
import { clientAuthOf, isSasl, isTls } from './listeners';

function ListenerRow({ listener: l, use }: { listener: Listener; use: string }) {
  return (
    <Table.Tr>
      <Table.Td>
        <Text size="sm" ff="monospace">
          {l.name}
        </Text>
      </Table.Td>
      <Table.Td>{l.port}</Table.Td>
      <Table.Td>{l.protocol}</Table.Td>
      <Table.Td>{isSasl(l) ? (l.mechanisms ?? []).join(', ') : '—'}</Table.Td>
      <Table.Td>{isTls(l) ? clientAuthOf(l) : '—'}</Table.Td>
      <Table.Td>
        <Text size="sm" c="dimmed">
          {use}
        </Text>
      </Table.Td>
    </Table.Tr>
  );
}

/** The listeners of a cluster and what uses them; registration names the listener Brokerium connects to. */
export function ListenersTable({ listeners: ls, registration }: { listeners: Listeners; registration?: string }) {
  return (
    <Table.ScrollContainer minWidth={620}>
      <Table striped withTableBorder verticalSpacing={6}>
        <Table.Thead>
          <Table.Tr>
            <Table.Th>Name</Table.Th>
            <Table.Th>Port</Table.Th>
            <Table.Th>Protocol</Table.Th>
            <Table.Th>SASL mechanisms</Table.Th>
            <Table.Th>Client certificates</Table.Th>
            <Table.Th>Use</Table.Th>
          </Table.Tr>
        </Table.Thead>
        <Table.Tbody>
          {ls.clients.map((l) => (
            <ListenerRow
              key={l.name}
              listener={l}
              use={['clients', ...(l.name === ls.interBroker ? ['inter-broker'] : []), ...(l.name === registration ? ['Brokerium'] : [])].join(
                ', ',
              )}
            />
          ))}
          <ListenerRow listener={ls.controller} use="controllers" />
          {ls.transition?.controller && (
            <ListenerRow
              listener={ls.transition.controller}
              use={ls.transition.phase === 'add' ? 'controllers, until the nodes switch to it' : 'controllers, until it is removed'}
            />
          )}
        </Table.Tbody>
      </Table>
    </Table.ScrollContainer>
  );
}
