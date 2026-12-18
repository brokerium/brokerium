// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { ActionIcon, Alert, Button, Group, Stack, Text, TextInput } from '@mantine/core';
import { IconAlertTriangle, IconPlus, IconTrash } from '@tabler/icons-react';
import { Link } from 'react-router';

import { EnterpriseBadge } from '../../components/badges';
import { HOST_PATH_DEFAULTS, type HostPathsForm } from './hostPaths';

function Title() {
  return (
    <Group gap="xs">
      <Text size="sm" fw={500}>
        Kafka directories
      </Text>
      <EnterpriseBadge size="xs" />
    </Group>
  );
}

/** The Kafka directories of a new host, for its install command. */
export function HostPathsSection({
  form,
  error,
  onChange,
}: {
  form: HostPathsForm;
  /** Why the server refused the directories. */
  error?: string;
  onChange: (form: HostPathsForm) => void;
}) {
  const setDataDir = (index: number, value: string) =>
    onChange({ ...form, dataDirs: form.dataDirs.map((d, i) => (i === index ? value : d)) });
  return (
    <Stack gap="xs">
      <Title />
      <Text size="xs" c="dimmed">
        Optional. The install script creates the directories for the kafka account and checks them before it changes
        anything; empty fields keep the defaults.
      </Text>
      {form.dataDirs.map((dir, index) => (
        <Group key={index} gap="xs" align="flex-end" wrap="nowrap">
          <TextInput
            style={{ flex: 1 }}
            label={index === 0 ? 'Data directories (log.dirs)' : undefined}
            description={index === 0 ? 'Several directories, one per disk, for JBOD' : undefined}
            placeholder={index === 0 ? HOST_PATH_DEFAULTS.dataDir : 'Another data directory'}
            value={dir}
            onChange={(e) => setDataDir(index, e.currentTarget.value)}
          />
          {form.dataDirs.length > 1 && (
            <ActionIcon
              variant="subtle"
              color="gray"
              size="lg"
              aria-label={`Remove data directory ${index + 1}`}
              onClick={() => onChange({ ...form, dataDirs: form.dataDirs.filter((_, i) => i !== index) })}
            >
              <IconTrash size={16} />
            </ActionIcon>
          )}
        </Group>
      ))}
      <Group>
        <Button
          variant="subtle"
          size="xs"
          leftSection={<IconPlus size={14} />}
          onClick={() => onChange({ ...form, dataDirs: [...form.dataDirs, ''] })}
        >
          Add a data directory
        </Button>
      </Group>
      <TextInput
        label="Metadata directory (metadata.log.dir)"
        description="One of the data directories or a directory apart from them"
        placeholder="The first data directory"
        value={form.metadataDir}
        onChange={(e) => onChange({ ...form, metadataDir: e.currentTarget.value })}
      />
      <TextInput
        label="Kafka log directory (LOG_DIR)"
        placeholder={HOST_PATH_DEFAULTS.logDir}
        value={form.logDir}
        onChange={(e) => onChange({ ...form, logDir: e.currentTarget.value })}
      />
      <TextInput
        label="Installation directory"
        description="Where the agent installs the Kafka releases"
        placeholder={HOST_PATH_DEFAULTS.kafkaDir}
        value={form.kafkaDir}
        onChange={(e) => onChange({ ...form, kafkaDir: e.currentTarget.value })}
      />
      {error && (
        <Alert color="red" variant="light" icon={<IconAlertTriangle size={18} />}>
          {error}
        </Alert>
      )}
    </Stack>
  );
}

export function LockedHostPaths({ reason }: { reason?: string }) {
  return (
    <Alert color="gray" variant="light" title={<Title />}>
      <Text size="sm">
        {reason}. See <Link to="/license">License</Link> for the features of Brokerium Enterprise.
      </Text>
    </Alert>
  );
}
