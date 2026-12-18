// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { Button, Group, Paper, Stack, Switch, Text, TextInput } from '@mantine/core';
import { IconSearch } from '@tabler/icons-react';
import { type ReactNode, useState } from 'react';

import type { ConfigurationKey } from '../api/configuration';
import { type ConfigurationForm, filterKeys } from './configuration';

const PAGE = 50;

interface AllKeysProps {
  keys: ConfigurationKey[];
  /** The minor release of the catalog. */
  line: string;
  form: ConfigurationForm;
  table: (keys: ConfigurationKey[], perBroker: boolean) => ReactNode;
}

/** Every key of the catalog of the release, with a search over names and documentation. */
export function AllKeys({ keys, line, form, table }: AllKeysProps) {
  const [query, setQuery] = useState('');
  const [onlySet, setOnlySet] = useState(false);
  const [limit, setLimit] = useState(PAGE);
  const shown = filterKeys(keys, query, onlySet, form);
  return (
    <Stack gap="sm">
      <Group gap="sm">
        <TextInput
          placeholder="Search keys and their documentation"
          leftSection={<IconSearch size={14} />}
          value={query}
          onChange={(e) => {
            setQuery(e.currentTarget.value);
            setLimit(PAGE);
          }}
          w={340}
        />
        <Switch label="Only keys the configuration sets" checked={onlySet} onChange={(e) => setOnlySet(e.currentTarget.checked)} />
        <Text size="sm" c="dimmed">
          {shown.length} of {keys.length} keys of Kafka {line}
        </Text>
      </Group>
      <Paper withBorder radius="md" p="xs">
        {table(shown.slice(0, limit), true)}
      </Paper>
      {shown.length > limit && (
        <Group justify="center">
          <Button variant="subtle" size="xs" onClick={() => setLimit((l) => l + PAGE * 4)}>
            Show more ({shown.length - limit} hidden)
          </Button>
        </Group>
      )}
    </Stack>
  );
}
