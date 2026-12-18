// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

import { Alert, Anchor, Badge, Group, List, Select, SimpleGrid, Stack, Table, Text, Tooltip } from '@mantine/core';
import { IconAlertOctagon, IconAlertTriangle, IconArrowBigUpLines, IconFlagCheck, IconInfoCircle } from '@tabler/icons-react';
import { upgradeSections } from '@ee';
import { useState } from 'react';

import { useNodes } from '../../api/nodes';
import type { KafkaDefect, UpgradeReport } from '../../api/types';
import { useUpgradeTargets } from '../../api/upgrades';
import { FeaturesTable } from '../../components/FeaturesTable';
import { GatedButton } from '../../components/Gated';
import { usePlanner } from '../../components/operations/plannerContext';
import { PageLoader, QueryError } from '../../components/QueryState';
import { RelativeTime } from '../../components/RelativeTime';
import { StatCard } from '../../components/StatCard';
import { kraftVersionOf, quorumKindLabel } from '../../lib/quorum';
import {
  blockedTargets,
  defectsByVersion,
  defectText,
  proposedTarget,
  releaseSourceText,
  targetOptions,
} from '../../lib/upgrades';
import { useClusterContext } from './clusterContext';
import { Section, TabNotAvailable } from './common';

function DefectList({ defects }: { defects: KafkaDefect[] }) {
  return (
    <List size="sm" spacing={4}>
      {defects.map((d) => (
        <List.Item key={d.id}>
          <Anchor href={d.url} target="_blank" rel="noreferrer" size="sm">
            {d.id}
          </Anchor>
          : {defectText(d)}
        </List.Item>
      ))}
    </List>
  );
}

function AgentNodes({ clusterId, report }: { clusterId: string; report: UpgradeReport | undefined }) {
  const nodes = useNodes(clusterId);
  if (nodes.isPending) return <PageLoader />;
  if (nodes.error && !nodes.data) return <QueryError error={nodes.error} onRetry={() => void nodes.refetch()} />;
  const list = [...(nodes.data ?? [])].sort((a, b) => (a.kafkaNodeId ?? 0) - (b.kafkaNodeId ?? 0));
  if (list.length === 0) {
    return (
      <Text size="sm" c="dimmed">
        No agent nodes are attached to this cluster. Versions of nodes without brokerium-agent are not known.
      </Text>
    );
  }
  const defects = defectsByVersion(report);
  return (
    <Table.ScrollContainer minWidth={820}>
      <Table striped verticalSpacing="xs">
        <Table.Thead>
          <Table.Tr>
            <Table.Th>Node</Table.Th>
            <Table.Th>Role</Table.Th>
            <Table.Th>Kafka node id</Table.Th>
            <Table.Th>Version</Table.Th>
            <Table.Th>Installed versions</Table.Th>
            <Table.Th>Java</Table.Th>
            <Table.Th>Kafka</Table.Th>
            <Table.Th>Agent</Table.Th>
          </Table.Tr>
        </Table.Thead>
        <Table.Tbody>
          {list.map((n) => {
            const version = n.status.kafkaProcess?.version || n.status.activeVersion || '';
            return (
              <Table.Tr key={n.id}>
                <Table.Td>
                  <Text size="sm" fw={600}>
                    {n.name}
                  </Text>
                  <Text size="xs" c="dimmed">
                    {n.hostname}
                  </Text>
                </Table.Td>
                <Table.Td>{n.role || '—'}</Table.Td>
                <Table.Td>{n.kafkaNodeId ?? '—'}</Table.Td>
                <Table.Td>
                  <Group gap={6}>
                    <Text size="sm" ff="monospace">
                      {version || '—'}
                    </Text>
                    {(defects.get(version) ?? []).map((d) => (
                      <Tooltip key={d.id} label={defectText(d)} multiline maw={360} withArrow>
                        <Badge size="xs" color="orange" variant="light">
                          {d.id}
                        </Badge>
                      </Tooltip>
                    ))}
                  </Group>
                </Table.Td>
                <Table.Td>
                  <Text size="sm" ff="monospace">
                    {(n.status.installedVersions ?? []).join(', ') || '—'}
                  </Text>
                </Table.Td>
                <Table.Td>
                  <Text size="sm" ff="monospace">
                    {n.status.javaVersion || '—'}
                  </Text>
                </Table.Td>
                <Table.Td>
                  <Badge size="sm" variant="light" color={n.status.running ? 'green' : 'gray'}>
                    {n.status.running ? 'running' : 'stopped'}
                  </Badge>
                </Table.Td>
                <Table.Td>
                  <Group gap={6}>
                    <Badge size="sm" variant="dot" color={n.connected ? 'green' : 'red'}>
                      {n.connected ? 'connected' : 'offline'}
                    </Badge>
                    <RelativeTime value={n.lastSeenAt} size="xs" c="dimmed" />
                  </Group>
                </Table.Td>
              </Table.Tr>
            );
          })}
        </Table.Tbody>
      </Table>
    </Table.ScrollContainer>
  );
}

export default function UpgradeTab() {
  const { clusterId, caps, view, snapshot } = useClusterContext();
  const planner = usePlanner();
  const targets = useUpgradeTargets(clusterId, caps.upgradeVersion);
  const [chosen, setChosen] = useState<string | null>(null);

  if (!caps.upgradeVersion && !caps.finalizeFeatures) return <TabNotAvailable what="Version management" />;

  const report = targets.data;
  const options = targetOptions(report);
  const offered = options.flatMap((g) => g.items.map((i) => i.value));
  const version = chosen !== null && offered.includes(chosen) ? chosen : proposedTarget(report);
  const target = report?.targets.find((t) => t.version === version);
  const blocked = blockedTargets(report);
  const h = view.health;
  const metadataFeature = snapshot?.features.find((f) => f.name === 'metadata.version');
  const finalizable = (snapshot?.features ?? []).some((f) => f.finalized < f.supportedMax);
  const upgradeAvailability = planner.availability('rolling-upgrade');
  const finalizeAvailability = planner.availability('finalize-upgrade');
  const cautions = target?.warnings ?? [];

  return (
    <Stack gap="md">
      <SimpleGrid cols={{ base: 2, md: 4 }} spacing="sm">
        <StatCard label="metadata.version" value={h.metadataVersion || '—'} hint={metadataFeature ? `level ${metadataFeature.finalized}` : undefined} />
        <StatCard
          label="kraft.version"
          value={kraftVersionOf(snapshot?.features) ?? '—'}
          hint={quorumKindLabel(kraftVersionOf(snapshot?.features))}
        />
        <StatCard label="Brokers" value={`${h.brokersAlive}/${h.brokers}`} />
        <StatCard label="Controllers" value={h.voters || '—'} />
      </SimpleGrid>

      {report && report.current.defects.length > 0 && (
        <Alert color="orange" variant="light" icon={<IconAlertTriangle size={18} />} title="Known defects of the running release">
          <Text size="sm" mb={6}>
            The restarts of an upgrade meet them. Upgrade to a release that fixes them.
          </Text>
          <DefectList defects={report.current.defects} />
        </Alert>
      )}
      {report && report.current.notes.length > 0 && (
        <Alert color="gray" variant="light" icon={<IconInfoCircle size={18} />}>
          <List size="sm" spacing={4}>
            {report.current.notes.map((note) => (
              <List.Item key={note}>{note}</List.Item>
            ))}
          </List>
        </Alert>
      )}

      {upgradeSections.map(({ feature, Component }) => (
        <Component key={feature} clusterId={clusterId} />
      ))}

      <Section title="Agent nodes" description="Kafka and Java versions reported by brokerium-agent on the nodes of this cluster">
        <AgentNodes clusterId={clusterId} report={report} />
      </Section>

      {caps.upgradeVersion && (
        <Section
          title="Rolling upgrade"
          description="Installs the target release and restarts nodes one at a time behind the health gate. metadata.version stays unchanged until you finalize, so the upgrade can still be rolled back."
        >
          {targets.error && !report ? (
            <QueryError error={targets.error} title="Could not load the upgrade targets" onRetry={() => void targets.refetch()} />
          ) : (
            <Stack gap="sm">
              <Group align="flex-end" gap="sm">
                <Select
                  label="Target Kafka release"
                  placeholder={targets.isPending ? 'Loading releases' : 'No release to offer'}
                  data={options}
                  value={version || null}
                  onChange={setChosen}
                  disabled={offered.length === 0}
                  allowDeselect={false}
                  w={260}
                  styles={{ input: { fontFamily: 'var(--mantine-font-family-monospace)' } }}
                />
                <GatedButton
                  availability={upgradeAvailability}
                  leftSection={<IconArrowBigUpLines size={16} />}
                  disabled={!version}
                  loading={planner.pendingKey === 'rolling-upgrade'}
                  onClick={() => void planner.plan('rolling-upgrade', { version })}
                >
                  Plan rolling upgrade
                </GatedButton>
              </Group>
              {target && (target.defects.length > 0 || cautions.length > 0) && (
                <Alert color="orange" variant="light" icon={<IconAlertTriangle size={18} />} title={`Before upgrading to ${target.version}`}>
                  {cautions.length > 0 && (
                    <List size="sm" spacing={4} mb={target.defects.length > 0 ? 6 : 0}>
                      {cautions.map((w) => (
                        <List.Item key={w}>{w}</List.Item>
                      ))}
                    </List>
                  )}
                  {target.defects.length > 0 && <DefectList defects={target.defects} />}
                </Alert>
              )}
              {blocked && (
                <Alert color="gray" variant="light" icon={<IconInfoCircle size={18} />} title={`Not offered: ${blocked.range}`}>
                  <List size="sm" spacing={4}>
                    {blocked.newest.problems.map((p) => (
                      <List.Item key={p}>{p}</List.Item>
                    ))}
                  </List>
                </Alert>
              )}
              {report && (
                <Text size="xs" c="dimmed">
                  {releaseSourceText(report.releases)}
                </Text>
              )}
            </Stack>
          )}
        </Section>
      )}

      <Section
        title="Finalize upgrade"
        description="Raises metadata.version and the other features to the highest level supported by every node."
        actions={
          <GatedButton
            availability={finalizeAvailability}
            color="red"
            leftSection={<IconFlagCheck size={16} />}
            loading={planner.pendingKey === 'finalize-upgrade'}
            onClick={() => void planner.plan('finalize-upgrade', {})}
          >
            Plan finalization
          </GatedButton>
        }
      >
        <Stack gap="sm">
          <Alert color="red" icon={<IconAlertOctagon size={18} />} variant="light">
            Finalizing metadata.version cannot be undone: after it the cluster can no longer be downgraded to the previous
            Kafka version. Finalize only when every node runs the new version and the cluster is healthy. Confirmation
            requires typing the cluster name.
          </Alert>
          {!finalizable && snapshot && (
            <Text size="sm" c="dimmed">
              All features are already at the highest supported level.
            </Text>
          )}
          <FeaturesTable features={snapshot?.features ?? []} />
        </Stack>
      </Section>
    </Stack>
  );
}
