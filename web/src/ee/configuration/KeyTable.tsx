// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { ActionIcon, Badge, Group, Select, Stack, Table, Text, TextInput, Tooltip } from '@mantine/core';
import { IconInfoCircle, IconServer2 } from '@tabler/icons-react';
import type { ReactNode } from 'react';

import type { Availability } from '../../lib/capabilities';
import type { ConfigurationKey } from '../api/configuration';
import { type ConfigurationForm, currentSummary, defaultOf, keyAvailability, updateModeLabel } from './configuration';

interface ValueInputProps {
  catalogKey: ConfigurationKey;
  value: string;
  onChange: (value: string) => void;
  /** The default, shown greyed while the value is empty, and where it comes from. */
  placeholder: string;
  description?: ReactNode;
  availability: Availability;
  error?: string;
}

/** An input for a value of a key: a choice for booleans, text for the other types. */
export function ValueInput({ catalogKey, value, onChange, placeholder, description, availability, error }: ValueInputProps) {
  const disabled = !availability.allowed;
  const input =
    catalogKey.type === 'boolean' ? (
      <Select
        size="xs"
        data={['true', 'false']}
        value={value === '' ? null : value.toLowerCase()}
        onChange={(v) => onChange(v ?? '')}
        clearable
        placeholder={placeholder}
        description={description}
        disabled={disabled}
        error={error}
        aria-label={catalogKey.name}
      />
    ) : (
      <TextInput
        size="xs"
        value={value}
        onChange={(e) => onChange(e.currentTarget.value)}
        placeholder={placeholder}
        description={description}
        disabled={disabled}
        error={error}
        aria-label={catalogKey.name}
        styles={{ input: { fontFamily: 'var(--mantine-font-family-monospace)' } }}
      />
    );
  if (!disabled || !availability.reason) return input;
  return (
    <Tooltip label={availability.reason} multiline maw={360} withArrow>
      <div>{input}</div>
    </Tooltip>
  );
}

interface KeyTableProps {
  keys: ConfigurationKey[];
  form: ConfigurationForm;
  /** The minor release of the catalog. */
  line: string;
  brokers: number;
  staticAllowed: boolean;
  staticReason?: string;
  /** Whether the user may change the configuration at all. */
  editable: Availability;
  /** Messages of invalid values, by key, and by "key@broker" for values of single brokers. */
  errors: Record<string, string>;
  onChange: (name: string, value: string) => void;
  /** Opens the values of single brokers of a key; the view of all keys offers them. */
  onBrokerValues?: (key: ConfigurationKey) => void;
  /** Shows what the brokers report; clusters that Brokerium has yet to create have no brokers. */
  reported?: boolean;
}

/** Keys with their documentation and update mode, the value of the configuration and what the brokers report. */
export function KeyTable({
  keys,
  form,
  line,
  brokers,
  staticAllowed,
  staticReason,
  editable,
  errors,
  onChange,
  onBrokerValues,
  reported = true,
}: KeyTableProps) {
  if (keys.length === 0) {
    return (
      <Text size="sm" c="dimmed" ta="center" py="sm">
        No keys match.
      </Text>
    );
  }
  return (
    <Table.ScrollContainer minWidth={reported ? 860 : 560}>
      <Table verticalSpacing={6} highlightOnHover>
        <Table.Thead>
          <Table.Tr>
            <Table.Th w={reported ? '34%' : '50%'}>Key</Table.Th>
            <Table.Th w={reported ? '33%' : undefined}>Value</Table.Th>
            {reported && <Table.Th>Brokers report</Table.Th>}
            {onBrokerValues && <Table.Th w={44} />}
          </Table.Tr>
        </Table.Thead>
        <Table.Tbody>
          {keys.map((k) => {
            const own = keyAvailability(k, staticAllowed, staticReason);
            const availability = editable.allowed ? own : editable;
            const fallback = defaultOf(k, line);
            const brokerValues = Object.entries(form.brokers).filter(([, values]) => (values[k.name] ?? '') !== '').length;
            const brokerError = Object.keys(errors).find((field) => field.startsWith(`${k.name}@`));
            return (
              <Table.Tr key={k.name}>
                <Table.Td>
                  <Stack gap={4}>
                    <Group gap={6} wrap="nowrap">
                      <Text size="sm" ff="monospace" fw={500} style={{ wordBreak: 'break-all' }}>
                        {k.name}
                      </Text>
                      {k.documentation && (
                        <Tooltip label={k.documentation} multiline maw={460} withArrow>
                          <IconInfoCircle size={14} color="var(--mantine-color-dimmed)" aria-label={`About ${k.name}`} />
                        </Tooltip>
                      )}
                    </Group>
                    <Group gap={4}>
                      <Badge size="xs" variant="light" color={k.readOnly ? 'grape' : 'cyan'}>
                        {updateModeLabel(k.updateMode)}
                      </Badge>
                      {k.owned && (
                        <Badge size="xs" variant="outline" color="gray">
                          set by Brokerium
                        </Badge>
                      )}
                      {k.unknown && (
                        <Badge size="xs" variant="light" color="orange">
                          not in Kafka {line}
                        </Badge>
                      )}
                      {brokerValues > 0 && (
                        <Badge size="xs" variant="outline" color="indigo">
                          {brokerValues} broker value(s)
                        </Badge>
                      )}
                    </Group>
                    {brokerError && (
                      <Text size="xs" c="red">
                        {errors[brokerError]}
                      </Text>
                    )}
                  </Stack>
                </Table.Td>
                <Table.Td>
                  <ValueInput
                    catalogKey={k}
                    value={form.cluster[k.name] ?? ''}
                    onChange={(value) => onChange(k.name, value)}
                    placeholder={fallback.value ?? 'no default'}
                    description={fallback.source}
                    availability={availability}
                    error={errors[k.name]}
                  />
                </Table.Td>
                {reported && (
                  <Table.Td>
                    <Text size="xs" ff="monospace" c="dimmed" style={{ wordBreak: 'break-all' }}>
                      {currentSummary(k.current, brokers)}
                    </Text>
                  </Table.Td>
                )}
                {onBrokerValues && (
                  <Table.Td>
                    {!k.readOnly && (
                      <Tooltip label="Values of single brokers" withArrow>
                        <ActionIcon
                          variant="subtle"
                          size="sm"
                          disabled={!availability.allowed}
                          onClick={() => onBrokerValues(k)}
                          aria-label={`Values of single brokers for ${k.name}`}
                        >
                          <IconServer2 size={14} />
                        </ActionIcon>
                      </Tooltip>
                    )}
                  </Table.Td>
                )}
              </Table.Tr>
            );
          })}
        </Table.Tbody>
      </Table>
    </Table.ScrollContainer>
  );
}
