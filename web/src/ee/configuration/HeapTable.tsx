// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { Table, Text, TextInput } from '@mantine/core';

import type { Availability } from '../../lib/capabilities';
import type { DefaultHeaps } from '../api/configuration';
import { type ConfigurationForm, type HeapForm, heapSourceLabel, parseHeap } from './configuration';

export type HeapField = 'brokerHeap' | 'controllerHeap';

interface HeapTableProps {
  form: ConfigurationForm;
  defaults: DefaultHeaps;
  /** Whether the heaps can change, and why not. */
  availability: Availability;
  /** Messages of invalid heaps, by field. */
  errors: Record<string, string>;
  onChange: (field: HeapField, heap: HeapForm) => void;
}

/** The -Xms and -Xmx of brokers and combined nodes and of controllers, with the defaults greyed. */
export function HeapTable({ form, defaults, availability, errors, onChange }: HeapTableProps) {
  const source = heapSourceLabel(defaults.source);
  const rows: { field: HeapField; label: string; heap: HeapForm; fallback: HeapForm }[] = [
    { field: 'brokerHeap', label: 'Brokers and combined nodes', heap: form.brokerHeap, fallback: parseHeap(defaults.broker) },
    { field: 'controllerHeap', label: 'Controllers', heap: form.controllerHeap, fallback: parseHeap(defaults.controller) },
  ];
  return (
    <Table verticalSpacing={6}>
      <Table.Thead>
        <Table.Tr>
          <Table.Th>Nodes</Table.Th>
          <Table.Th>Initial heap (-Xms)</Table.Th>
          <Table.Th>Maximum heap (-Xmx)</Table.Th>
        </Table.Tr>
      </Table.Thead>
      <Table.Tbody>
        {rows.map((r) => (
          <Table.Tr key={r.field}>
            <Table.Td>
              <Text size="sm">{r.label}</Text>
              {errors[r.field] && (
                <Text size="xs" c="red">
                  {errors[r.field]}
                </Text>
              )}
            </Table.Td>
            {(['xms', 'xmx'] as const).map((part) => (
              <Table.Td key={part}>
                <TextInput
                  size="xs"
                  value={r.heap[part]}
                  placeholder={r.fallback[part]}
                  description={source}
                  disabled={!availability.allowed}
                  title={availability.allowed ? undefined : availability.reason}
                  aria-label={`${r.label}: ${part === 'xms' ? 'initial' : 'maximum'} heap`}
                  onChange={(e) => onChange(r.field, { ...r.heap, [part]: e.currentTarget.value })}
                  styles={{ input: { fontFamily: 'var(--mantine-font-family-monospace)' } }}
                />
              </Table.Td>
            ))}
          </Table.Tr>
        ))}
      </Table.Tbody>
    </Table>
  );
}
