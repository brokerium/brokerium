// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { Button, Group, Modal, Stack, Table, Text } from '@mantine/core';
import { useState } from 'react';

import type { ConfigurationKey, ConfigurationView } from '../api/configuration';
import { valueError } from './configuration';
import { ValueInput } from './KeyTable';

interface BrokerValuesModalProps {
  catalogKey: ConfigurationKey;
  view: ConfigurationView;
  /** The values of single brokers in the form, by node id. */
  values: Record<string, string>;
  /** The value of the key for the whole cluster in the form. */
  clusterValue: string;
  onSave: (values: Record<string, string>) => void;
  onClose: () => void;
}

/** Edits the values of one dynamic key for single brokers. */
export function BrokerValuesModal({ catalogKey, view, values, clusterValue, onSave, onClose }: BrokerValuesModalProps) {
  const [draft, setDraft] = useState<Record<string, string>>(values);
  const errors = Object.fromEntries(
    Object.entries(draft)
      .map(([id, v]) => [id, valueError(catalogKey, v)] as const)
      .filter((entry): entry is readonly [string, string] => entry[1] !== undefined),
  );
  const inherited = clusterValue || catalogKey.brokerium?.value || catalogKey.default || 'no default';
  return (
    <Modal opened onClose={onClose} size="lg" centered title={<Text fw={600}>{catalogKey.name} on single brokers</Text>}>
      <Stack>
        <Text size="sm" c="dimmed">
          A broker without a value of its own uses the value for the whole cluster ({inherited}). Values of single brokers
          change at runtime.
        </Text>
        <Table verticalSpacing={6}>
          <Table.Thead>
            <Table.Tr>
              <Table.Th>Broker</Table.Th>
              <Table.Th>Value</Table.Th>
            </Table.Tr>
          </Table.Thead>
          <Table.Tbody>
            {view.brokers.map((b) => (
              <Table.Tr key={b.id}>
                <Table.Td>
                  <Text size="sm" fw={600}>
                    {b.id}
                  </Text>
                  <Text size="xs" c="dimmed">
                    {b.host}
                    {b.alive ? '' : ', not serving'}
                  </Text>
                </Table.Td>
                <Table.Td>
                  <ValueInput
                    catalogKey={catalogKey}
                    value={draft[b.id] ?? ''}
                    onChange={(v) => setDraft((d) => ({ ...d, [b.id]: v }))}
                    placeholder={inherited}
                    availability={{ allowed: true }}
                    error={errors[b.id]}
                  />
                </Table.Td>
              </Table.Tr>
            ))}
          </Table.Tbody>
        </Table>
        <Group justify="flex-end">
          <Button variant="default" onClick={onClose}>
            Cancel
          </Button>
          <Button
            disabled={Object.keys(errors).length > 0}
            onClick={() => {
              onSave(draft);
              onClose();
            }}
          >
            Keep
          </Button>
        </Group>
      </Stack>
    </Modal>
  );
}
