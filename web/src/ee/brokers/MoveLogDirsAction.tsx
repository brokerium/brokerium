// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { Alert, Badge, Code, Group, NumberInput, SegmentedControl, Select, Stack, Table, Text } from '@mantine/core';
import { IconAlertTriangle, IconFolders } from '@tabler/icons-react';
import { useState } from 'react';

import { useNodes } from '../../api/nodes';
import { EnterpriseBadge } from '../../components/badges';
import { GatedButton } from '../../components/Gated';
import { usePlanner } from '../../components/operations/plannerContext';
import { PageLoader, QueryError } from '../../components/QueryState';
import { useFeature } from '../../hooks/useFeature';
import { formatBytes } from '../../lib/format';
import { useClusterContext } from '../../routes/cluster/clusterContext';
import { ParamsModal } from '../../routes/cluster/common';
import { CONFIGURATION } from '../features';
import {
  type BrokerDir,
  brokerLabel,
  changesLogDirs,
  choiceLabel,
  type DirChoice,
  dirChoices,
  logDirBroker,
  logDirsChange,
  MOVE_LOG_DIRS,
  moveLogDirsParams,
  movesReplicas,
  restartText,
} from './logDirs';

/** Plans move-log-dirs for a broker of a cluster that Brokerium runs on agent or Docker nodes. */
export function MoveLogDirsAction({ clusterId }: { clusterId: string }) {
  const { cluster } = useClusterContext();
  const planner = usePlanner();
  const { availability: licensed } = useFeature(CONFIGURATION);
  const [opened, setOpened] = useState(false);
  if (cluster.provider !== 'agent' && cluster.provider !== 'docker') return null;
  return (
    <>
      <GatedButton
        availability={planner.namedAvailability(MOVE_LOG_DIRS)}
        variant="default"
        leftSection={<IconFolders size={16} />}
        rightSection={licensed.allowed ? undefined : <EnterpriseBadge size="xs" />}
        onClick={() => setOpened(true)}
      >
        Log directories
      </GatedButton>
      {opened && (
        <MoveLogDirsModal clusterId={clusterId} docker={cluster.provider === 'docker'} onClose={() => setOpened(false)} />
      )}
    </>
  );
}

function MoveLogDirsModal({ clusterId, docker, onClose }: { clusterId: string; docker: boolean; onClose: () => void }) {
  const { snapshot } = useClusterContext();
  const planner = usePlanner();
  const nodes = useNodes(clusterId);
  const [brokerId, setBrokerId] = useState<number | null>(null);
  const [choices, setChoices] = useState<Record<string, DirChoice>>({});
  const [throttle, setThrottle] = useState<number | ''>('');

  const list = nodes.data;
  const brokers = list
    ? [...(snapshot?.brokers ?? [])].sort((a, b) => a.id - b.id).map((b) => logDirBroker(b, list, docker))
    : [];
  const broker = brokers.find((b) => b.id === brokerId);
  const change = logDirsChange(broker?.dirs ?? [], choices);
  const ready = broker !== undefined && !broker.unavailable && changesLogDirs(change) && !change.error;

  return (
    <ParamsModal
      opened
      onClose={onClose}
      size="lg"
      title="Move log directories"
      description="Added directories join the log.dirs of the broker. Its replicas leave the emptied directories, which stay in log.dirs, and the retired ones, which then leave it. Every phase runs behind a health gate."
      planning={planner.pendingKey === MOVE_LOG_DIRS}
      disabled={!ready}
      onPlan={() =>
        broker ? planner.planNamed(MOVE_LOG_DIRS, moveLogDirsParams(broker.id, change, throttle)) : Promise.resolve(false)
      }
    >
      {nodes.isPending && <PageLoader />}
      {nodes.error && <QueryError error={nodes.error} onRetry={() => void nodes.refetch()} />}
      {list && (
        <Select
          label="Broker"
          placeholder="Choose a broker"
          data={brokers.map((b) => ({ value: b.id, label: brokerLabel(b) }))}
          value={brokerId}
          onChange={(id) => {
            setBrokerId(id);
            setChoices({});
          }}
          allowDeselect={false}
        />
      )}
      {broker?.unavailable && (
        <Alert color="yellow" variant="light" icon={<IconAlertTriangle size={18} />}>
          {broker.unavailable}
        </Alert>
      )}
      {broker && !broker.unavailable && (
        <>
          <Stack gap={4}>
            <Text size="sm" fw={500}>
              Data directories that the agent of {broker.node} reports
            </Text>
            <DirsTable
              dirs={broker.dirs}
              choices={choices}
              onChoose={(path, choice) => setChoices((current) => ({ ...current, [path]: choice }))}
            />
            {!docker && (
              <Text size="xs" c="dimmed">
                A directory that the agent does not report yet appears here once the install command of the host ran again
                with it.
              </Text>
            )}
          </Stack>
          {changesLogDirs(change) && (
            <Stack gap={4}>
              <Text size="sm">
                log.dirs afterwards: <Code>{change.logDirs.join(',')}</Code>
              </Text>
              {movesReplicas(change) && <Text size="sm">Replicas to move: {formatBytes(change.dataToMoveBytes)}</Text>}
              <Text size="sm" c="dimmed">
                {restartText(change)}
              </Text>
              {change.error && (
                <Text size="sm" c="red">
                  {change.error}
                </Text>
              )}
            </Stack>
          )}
          {movesReplicas(change) && (
            <NumberInput
              label="Throttle (MiB/s)"
              description="Limits the moves between the directories of the broker; 50 MiB/s when empty. The throttle is always removed at the end."
              min={1}
              value={throttle}
              onChange={(v) => setThrottle(v === '' ? '' : Number(v))}
            />
          )}
        </>
      )}
    </ParamsModal>
  );
}

interface DirsTableProps {
  dirs: BrokerDir[];
  choices: Readonly<Record<string, DirChoice>>;
  onChoose: (path: string, choice: DirChoice) => void;
}

function DirsTable({ dirs, choices, onChoose }: DirsTableProps) {
  return (
    <Table verticalSpacing={6} fz="sm">
      <Table.Thead>
        <Table.Tr>
          <Table.Th>Directory</Table.Th>
          <Table.Th ta="right">Data</Table.Th>
          <Table.Th ta="right">Free</Table.Th>
          <Table.Th>Change</Table.Th>
        </Table.Tr>
      </Table.Thead>
      <Table.Tbody>
        {dirs.map((d) => (
          <Table.Tr key={d.path}>
            <Table.Td>
              <Group gap={6} wrap="nowrap">
                <Text size="sm" ff="monospace">
                  {d.path}
                </Text>
                {d.inLogDirs && (
                  <Badge size="xs" variant="light" tt="none" ff="monospace">
                    log.dirs
                  </Badge>
                )}
                {d.metadata && (
                  <Badge size="xs" variant="light" color="gray">
                    metadata
                  </Badge>
                )}
              </Group>
            </Table.Td>
            <Table.Td ta="right">{d.dataBytes === null ? '—' : formatBytes(d.dataBytes)}</Table.Td>
            <Table.Td ta="right">{d.freeBytes === null ? '—' : formatBytes(d.freeBytes)}</Table.Td>
            <Table.Td>
              <SegmentedControl
                size="xs"
                data={dirChoices(d).map((choice) => ({ value: choice, label: choiceLabel(choice, d) }))}
                value={choices[d.path] ?? 'unchanged'}
                onChange={(choice) => onChoose(d.path, choice)}
              />
            </Table.Td>
          </Table.Tr>
        ))}
      </Table.Tbody>
    </Table>
  );
}
