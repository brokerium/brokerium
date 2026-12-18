// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { Alert, Button, Group, Modal, MultiSelect, Stack, Table, Text } from '@mantine/core';
import { IconAlertTriangle, IconEraser } from '@tabler/icons-react';
import { useMemo, useState } from 'react';

import { errorMessage } from '../../api/errors';
import type { GroupDetail } from '../../api/types';
import { EnterpriseBadge } from '../../components/badges';
import { confirmAction } from '../../components/confirm';
import { GatedButton } from '../../components/Gated';
import { notifySuccess } from '../../components/notify';
import { useFeature } from '../../hooks/useFeature';
import { usePermissions } from '../../hooks/usePermissions';
import { capabilityAvailability, withRole } from '../../lib/capabilities';
import { formatNumber, pluralize } from '../../lib/format';
import { useClusterContext } from '../../routes/cluster/clusterContext';
import { type DeleteOffsetsRequest, type DeleteOffsetsResult, useDeleteOffsets } from '../api/groupTools';
import { CONFIGURATION } from '../features';

interface GroupProps {
  clusterId: string;
  group: GroupDetail;
}

export function DeleteOffsetsAction({ clusterId, group }: GroupProps) {
  const { caps } = useClusterContext();
  const { user } = usePermissions();
  const { availability: licensed } = useFeature(CONFIGURATION);
  const committed = group.partitions.some((p) => p.committed >= 0);
  const manage = withRole(capabilityAvailability(caps, 'manageGroups'), user?.role);
  const availability = !licensed.allowed
    ? licensed
    : manage.allowed && !committed
      ? { allowed: false, reason: 'The group has no committed offsets' }
      : manage;
  const [opened, setOpened] = useState(false);
  return (
    <>
      <GatedButton
        availability={availability}
        variant="default"
        leftSection={<IconEraser size={16} />}
        rightSection={licensed.allowed ? undefined : <EnterpriseBadge size="xs" />}
        onClick={() => setOpened(true)}
      >
        Delete offsets
      </GatedButton>
      {opened && <DeleteOffsetsModal clusterId={clusterId} group={group} onClose={() => setOpened(false)} />}
    </>
  );
}

function DeleteOffsetsModal({ clusterId, group, onClose }: GroupProps & { onClose: () => void }) {
  const del = useDeleteOffsets(clusterId, group.group);
  const [topics, setTopics] = useState<string[]>([]);
  const [partitions, setPartitions] = useState<string[]>([]);
  const [result, setResult] = useState<DeleteOffsetsResult | null>(null);

  const share = group.type === 'share';
  const committed = useMemo(() => group.partitions.filter((p) => p.committed >= 0), [group.partitions]);
  const topicNames = useMemo(() => [...new Set(committed.map((p) => p.topic))].sort(), [committed]);
  const choosePartitions = topics.length === 1 && !share;
  const topicPartitions = choosePartitions
    ? committed.filter((p) => p.topic === topics[0]).map((p) => String(p.partition))
    : [];
  const narrowed = choosePartitions && partitions.length > 0;
  const chosen = committed.filter(
    (p) => topics.includes(p.topic) && (!narrowed || partitions.includes(String(p.partition))),
  );

  const request = (): DeleteOffsetsRequest => ({
    topics: topics.map((topic) => (narrowed ? { topic, partitions: partitions.map(Number) } : { topic })),
  });

  const remove = async () => {
    const ok = await confirmAction({
      title: `Delete committed offsets of ${group.group}`,
      message: `The committed offsets of ${pluralize(chosen.length, 'partition')} of ${topics.join(', ')} are deleted. Consumers that read these topics again start from their auto.offset.reset position.`,
      confirmLabel: 'Delete offsets',
      typeToConfirm: group.group,
      typeToConfirmWhat: 'group id',
    });
    if (!ok) return;
    setResult(null);
    del.mutate(request(), {
      onSuccess: (res) => {
        if (res.failed === 0) {
          notifySuccess('Committed offsets deleted', `${pluralize(res.deleted, 'partition')} of group ${group.group}`);
          onClose();
          return;
        }
        setResult(res);
      },
    });
  };

  const failed = (result?.partitions ?? []).filter((p) => p.error);
  return (
    <Modal opened onClose={onClose} size="lg" centered title={<Text fw={600}>Delete committed offsets of {group.group}</Text>}>
      <Stack>
        <Text size="sm" c="dimmed">
          Removes committed offsets with Kafka&apos;s OffsetDelete, for example of topics the group no longer reads, whose
          lag would otherwise grow forever. Kafka keeps the offsets of topics that members of the group are subscribed to.
          {share && ' Share groups delete the offsets of whole topics, and only while no member is connected.'}
        </Text>
        {group.members > 0 && (
          <Alert color="yellow" icon={<IconAlertTriangle size={18} />} variant="light">
            The group has {pluralize(group.members, 'active member')}. Kafka refuses to delete the offsets of the topics
            they consume.
          </Alert>
        )}
        <MultiSelect
          label="Topics"
          placeholder="Choose topics"
          data={topicNames}
          value={topics}
          onChange={(value) => {
            setTopics(value);
            setPartitions([]);
            setResult(null);
          }}
          searchable
          clearable
          data-autofocus
        />
        {choosePartitions && (
          <MultiSelect
            label="Partitions"
            placeholder={partitions.length === 0 ? 'All partitions with committed offsets' : undefined}
            data={topicPartitions}
            value={partitions}
            onChange={(value) => {
              setPartitions(value);
              setResult(null);
            }}
            clearable
          />
        )}
        {topics.length > 0 && (
          <Text size="sm">Deletes the committed offsets of {pluralize(chosen.length, 'partition')}.</Text>
        )}
        {del.error && (
          <Alert color="red" icon={<IconAlertTriangle size={18} />} title="Could not delete committed offsets">
            {errorMessage(del.error)}
          </Alert>
        )}
        {result && (
          <Stack gap="xs">
            <Text size="sm" fw={500}>
              Deleted the offsets of {pluralize(result.deleted, 'partition')}; {formatNumber(result.failed)} failed.
            </Text>
            {(result.subscribed ?? []).length > 0 && (
              <Alert color="orange" icon={<IconAlertTriangle size={18} />} variant="light">
                The group is subscribed to {(result.subscribed ?? []).join(', ')}, so Kafka kept their offsets. Stop its
                consumers or remove the topics from their subscription first.
              </Alert>
            )}
            <Table withTableBorder verticalSpacing={4}>
              <Table.Thead>
                <Table.Tr>
                  <Table.Th>Topic</Table.Th>
                  <Table.Th>Partition</Table.Th>
                  <Table.Th>Error</Table.Th>
                </Table.Tr>
              </Table.Thead>
              <Table.Tbody>
                {failed.map((p) => (
                  <Table.Tr key={`${p.topic}-${p.partition}`}>
                    <Table.Td>
                      <Text size="sm" ff="monospace">
                        {p.topic}
                      </Text>
                    </Table.Td>
                    <Table.Td>{p.partition}</Table.Td>
                    <Table.Td>
                      <Text size="sm" c="red">
                        {p.error}
                      </Text>
                    </Table.Td>
                  </Table.Tr>
                ))}
              </Table.Tbody>
            </Table>
          </Stack>
        )}
        <Group justify="flex-end">
          <Button variant="default" onClick={onClose}>
            {result ? 'Close' : 'Cancel'}
          </Button>
          <Button color="red" onClick={() => void remove()} disabled={chosen.length === 0} loading={del.isPending}>
            Delete offsets
          </Button>
        </Group>
      </Stack>
    </Modal>
  );
}
