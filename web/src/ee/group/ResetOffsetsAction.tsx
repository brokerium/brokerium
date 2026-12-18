// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import {
  Alert,
  Badge,
  Button,
  Checkbox,
  Group,
  Modal,
  MultiSelect,
  NumberInput,
  ScrollArea,
  SegmentedControl,
  Select,
  Stack,
  Table,
  Text,
  TextInput,
  Tooltip,
} from '@mantine/core';
import { IconAlertTriangle, IconArrowRight, IconFlask, IconHistory } from '@tabler/icons-react';
import { useMemo, useState } from 'react';

import type { GroupDetail } from '../../api/types';
import { EnterpriseBadge } from '../../components/badges';
import { confirmAction } from '../../components/confirm';
import { GatedButton } from '../../components/Gated';
import { notifySuccess } from '../../components/notify';
import { useFeature } from '../../hooks/useFeature';
import { usePermissions } from '../../hooks/usePermissions';
import { capabilityAvailability, withRole } from '../../lib/capabilities';
import { formatNumber, pluralize } from '../../lib/format';
import { canResetOffsets } from '../../lib/groups';
import { useClusterContext } from '../../routes/cluster/clusterContext';
import { type ResetResult, type ResetStrategy, useResetGroupOffsets } from '../api/groupTools';
import { CONFIGURATION } from '../features';
import { DURATION_UNITS, type DurationUnit, EMPTY_FORM, lagDelta, type ResetForm, resetRequest, STRATEGIES } from './reset';

interface GroupProps {
  clusterId: string;
  group: GroupDetail;
}

export function ResetOffsetsAction({ clusterId, group }: GroupProps) {
  const { caps } = useClusterContext();
  const { user } = usePermissions();
  const { availability: licensed } = useFeature(CONFIGURATION);
  const availability = licensed.allowed ? withRole(capabilityAvailability(caps, 'manageGroups'), user?.role) : licensed;
  const [opened, setOpened] = useState(false);
  return (
    <>
      <GatedButton
        availability={availability}
        variant="default"
        leftSection={<IconHistory size={16} />}
        rightSection={licensed.allowed ? undefined : <EnterpriseBadge size="xs" />}
        onClick={() => setOpened(true)}
      >
        Advanced reset
      </GatedButton>
      {opened && <ResetOffsetsModal clusterId={clusterId} group={group} onClose={() => setOpened(false)} />}
    </>
  );
}

function signed(value: number): string {
  return `${value > 0 ? '+' : ''}${formatNumber(value)}`;
}

function ResetPreview({ result }: { result: ResetResult }) {
  const committed = result.offsets.length - result.failed;
  return (
    <Stack gap="xs">
      <Text size="sm" fw={500}>
        {result.dryRun
          ? `New offsets of ${pluralize(result.offsets.length, 'partition')}`
          : `Committed ${formatNumber(committed)} of ${pluralize(result.offsets.length, 'partition')}`}
        {' · '}lag {formatNumber(result.lagBefore)} → {formatNumber(result.lagAfter)} ({signed(lagDelta(result))})
      </Text>
      {result.offsets.length === 0 ? (
        <Text size="sm" c="dimmed">
          No partition would change.
        </Text>
      ) : (
        <ScrollArea.Autosize mah={360}>
          <Table withTableBorder striped verticalSpacing={4}>
            <Table.Thead>
              <Table.Tr>
                <Table.Th>Topic</Table.Th>
                <Table.Th>Partition</Table.Th>
                <Table.Th ta="right">From</Table.Th>
                <Table.Th />
                <Table.Th ta="right">To</Table.Th>
                <Table.Th ta="right">Delta</Table.Th>
                <Table.Th ta="right">Lag after</Table.Th>
              </Table.Tr>
            </Table.Thead>
            <Table.Tbody>
              {result.offsets.map((c) => (
                <Table.Tr key={`${c.topic}-${c.partition}`}>
                  <Table.Td>
                    <Text size="sm" ff="monospace">
                      {c.topic}
                    </Text>
                  </Table.Td>
                  <Table.Td>{c.partition}</Table.Td>
                  <Table.Td ta="right">{c.from < 0 ? '—' : formatNumber(c.from)}</Table.Td>
                  <Table.Td w={24}>
                    <IconArrowRight size={12} />
                  </Table.Td>
                  <Table.Td ta="right">
                    <Group gap={4} justify="flex-end" wrap="nowrap">
                      {c.clamped && (
                        <Tooltip label={`Limited to the log, which holds offsets ${c.start} to ${c.end}`} withArrow>
                          <Badge size="xs" variant="light" color="gray">
                            clamped
                          </Badge>
                        </Tooltip>
                      )}
                      {formatNumber(c.to)}
                    </Group>
                  </Table.Td>
                  <Table.Td ta="right">
                    {c.from < 0 ? (
                      '—'
                    ) : (
                      <Text size="sm" c={c.to < c.from ? 'orange.7' : c.to > c.from ? 'teal.7' : 'dimmed'}>
                        {signed(c.to - c.from)}
                      </Text>
                    )}
                  </Table.Td>
                  <Table.Td ta="right">
                    {c.error ? (
                      <Text size="sm" c="red">
                        {c.error}
                      </Text>
                    ) : (
                      formatNumber(c.lagAfter)
                    )}
                  </Table.Td>
                </Table.Tr>
              ))}
            </Table.Tbody>
          </Table>
        </ScrollArea.Autosize>
      )}
      {(result.skipped ?? []).length > 0 && (
        <Text size="xs" c="dimmed">
          Left alone without a committed offset to shift:{' '}
          {(result.skipped ?? []).map((s) => `${s.topic} ${s.partition}`).join(', ')}
        </Text>
      )}
    </Stack>
  );
}

function ResetOffsetsModal({ clusterId, group, onClose }: GroupProps & { onClose: () => void }) {
  const reset = useResetGroupOffsets(clusterId, group.group);
  const [form, setForm] = useState<ResetForm>(EMPTY_FORM);
  const [preview, setPreview] = useState<{ key: string; result: ResetResult } | null>(null);

  const topics = useMemo(() => [...new Set(group.partitions.map((p) => p.topic))].sort(), [group.partitions]);
  const oneTopic = !form.allTopics && form.topics.length === 1;
  const partitions = oneTopic
    ? group.partitions.filter((p) => p.topic === form.topics[0]).map((p) => String(p.partition))
    : [];
  const resettable = canResetOffsets(group.state, group.members);
  const request = resetRequest(form, true);
  const key = JSON.stringify(request);
  const current = preview !== null && preview.key === key ? preview.result : null;

  const update = (patch: Partial<ResetForm>) => setForm((f) => ({ ...f, ...patch }));

  const runDryRun = () => {
    if (!request) return;
    reset.mutate(request, { onSuccess: (result) => setPreview({ key, result }) });
  };

  const apply = async () => {
    const req = resetRequest(form, false);
    if (!req || !current) return;
    const topicCount = new Set(current.offsets.map((c) => c.topic)).size;
    const ok = await confirmAction({
      title: 'Reset offsets',
      message: `Commit new offsets for ${pluralize(current.offsets.length, 'partition')} of ${pluralize(topicCount, 'topic')} in group ${group.group}? Consumers resume from the new positions.`,
      confirmLabel: 'Reset offsets',
    });
    if (!ok) return;
    reset.mutate(req, {
      onSuccess: (result) => {
        if (result.failed === 0) {
          notifySuccess('Offsets reset', `${pluralize(result.offsets.length, 'partition')} of group ${group.group}`);
          onClose();
          return;
        }
        setPreview({ key, result });
      },
    });
  };

  return (
    <Modal opened onClose={onClose} size="xl" centered title={<Text fw={600}>Reset offsets of {group.group}</Text>}>
      <Stack>
        <Text size="sm" c="dimmed">
          Resets several topics at once, also by a number of records or a duration. The dry run shows the new offset and
          the lag of every partition; applying commits the offsets that the strategy gives at that moment, limited to the
          start and the end of each log.
        </Text>
        {!resettable && (
          <Alert color="yellow" icon={<IconAlertTriangle size={18} />} variant="light">
            The group has active members ({group.state}). Kafka resets offsets only for groups without members: stop the
            consumers first. Dry runs work in the meantime.
          </Alert>
        )}
        <Group align="flex-end" gap="sm">
          <MultiSelect
            label="Topics"
            placeholder={form.allTopics ? 'Every topic of the group' : 'Choose topics'}
            data={topics}
            value={form.allTopics ? [] : form.topics}
            onChange={(value) => update({ topics: value, partition: null })}
            disabled={form.allTopics}
            searchable
            clearable
            w={380}
          />
          <Checkbox
            mb={8}
            label="All topics of the group"
            checked={form.allTopics}
            onChange={(e) => update({ allTopics: e.currentTarget.checked, partition: null })}
          />
        </Group>
        <Group align="flex-end" gap="sm">
          <Select
            label="Reset to"
            w={220}
            data={STRATEGIES}
            value={form.strategy}
            onChange={(value) => value && update({ strategy: value as ResetStrategy })}
            allowDeselect={false}
          />
          {form.strategy === 'timestamp' && (
            <TextInput
              label="Time (local time)"
              type="datetime-local"
              step={1}
              w={230}
              value={form.time}
              onChange={(e) => update({ time: e.currentTarget.value })}
            />
          )}
          {form.strategy === 'duration' && (
            <>
              <NumberInput
                label="Back"
                w={110}
                min={1}
                allowDecimal={false}
                value={form.durationAmount}
                onChange={(value) => update({ durationAmount: value === '' ? '' : Number(value) })}
              />
              <Select
                label="Unit"
                w={130}
                data={DURATION_UNITS}
                value={form.durationUnit}
                onChange={(value) => value && update({ durationUnit: value as DurationUnit })}
                allowDeselect={false}
              />
            </>
          )}
          {form.strategy === 'shift' && (
            <>
              <SegmentedControl
                data={[
                  { value: 'back', label: 'Back' },
                  { value: 'forward', label: 'Forward' },
                ]}
                value={form.shiftBack ? 'back' : 'forward'}
                onChange={(value) => update({ shiftBack: value === 'back' })}
              />
              <NumberInput
                label="Records"
                w={140}
                min={1}
                allowDecimal={false}
                value={form.shiftRecords}
                onChange={(value) => update({ shiftRecords: value === '' ? '' : Number(value) })}
              />
            </>
          )}
          {form.strategy === 'offset' && (
            <>
              <Select
                label="Partition"
                w={130}
                data={partitions}
                value={form.partition === null ? null : String(form.partition)}
                onChange={(value) => update({ partition: value === null ? null : Number(value) })}
                disabled={!oneTopic}
              />
              <NumberInput
                label="Offset"
                w={160}
                min={0}
                allowDecimal={false}
                value={form.offset}
                onChange={(value) => update({ offset: value === '' ? '' : Number(value) })}
              />
            </>
          )}
        </Group>
        {form.strategy === 'offset' && !oneTopic && (
          <Text size="xs" c="dimmed">
            An offset applies to one partition: choose one topic, then its partition.
          </Text>
        )}
        <Group gap="xs">
          <Button
            variant="light"
            leftSection={<IconFlask size={16} />}
            onClick={runDryRun}
            disabled={request === null}
            loading={reset.isPending && reset.variables?.dryRun === true}
          >
            Dry run
          </Button>
          <Button
            color="orange"
            onClick={() => void apply()}
            disabled={!current?.dryRun || current.offsets.length === 0 || !resettable}
            loading={reset.isPending && reset.variables?.dryRun === false}
          >
            Apply reset
          </Button>
          {preview !== null && current === null && (
            <Text size="xs" c="dimmed">
              Parameters changed: run the dry run again.
            </Text>
          )}
        </Group>
        {current && <ResetPreview result={current} />}
      </Stack>
    </Modal>
  );
}
