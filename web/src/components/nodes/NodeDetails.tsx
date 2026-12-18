// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

import { Badge, Group, Modal, Stack, Table, Text, Title, Tooltip } from '@mantine/core';
import type { ReactNode } from 'react';

import type { AgentNode } from '../../api/types';
import { CAPABILITY_LABELS, type DetailRow, directoryRows, hostFactRows, loggingLabel } from '../../lib/nodes';
import { CopyText } from '../CopyText';
import { RelativeTime } from '../RelativeTime';

function Rows({ rows }: { rows: DetailRow[] }) {
  return (
    <Table withRowBorders={false} verticalSpacing={4} horizontalSpacing="xs">
      <Table.Tbody>
        {rows.map((r) => (
          <Table.Tr key={r.label}>
            <Table.Td w={200}>
              <Text size="sm" c="dimmed">
                {r.label}
              </Text>
            </Table.Td>
            <Table.Td>
              <Text size="sm" ff="monospace" style={{ overflowWrap: 'anywhere' }}>
                {r.value}
              </Text>
            </Table.Td>
          </Table.Tr>
        ))}
      </Table.Tbody>
    </Table>
  );
}

function Section({ title, children }: { title: string; children: ReactNode }) {
  return (
    <Stack gap={6}>
      <Title order={5}>{title}</Title>
      {children}
    </Stack>
  );
}

/** The agent, the directories and the host facts of a node. */
export function NodeDetailsModal({ node, onClose }: { node: AgentNode; onClose: () => void }) {
  const capabilities = node.capabilities ?? [];
  const directories = directoryRows(node.status);
  const facts = node.hostFacts;
  return (
    <Modal opened onClose={onClose} title={<Text fw={600}>Node {node.name}</Text>} size="xl">
      <Stack gap="lg">
        <Section title="Agent">
          <Rows rows={[{ label: 'Version', value: node.agentVersion || '—' }]} />
          {capabilities.length > 0 ? (
            <Group gap={6}>
              {capabilities.map((c) => (
                <Tooltip key={c} label={CAPABILITY_LABELS[c] ?? c} withArrow>
                  <Badge size="sm" variant="light">
                    {c}
                  </Badge>
                </Tooltip>
              ))}
            </Group>
          ) : (
            <Text size="sm" c="dimmed">
              No capabilities: the agent is older than 0.5.0. Run the install command of the node again to upgrade it.
            </Text>
          )}
          {node.sealPublicKey && (
            <Group gap="xs" wrap="nowrap">
              <Text size="sm" c="dimmed" w={200}>
                Seal key
              </Text>
              <CopyText value={node.sealPublicKey} maw={420} />
            </Group>
          )}
        </Section>
        <Section title="Directories">
          {directories.length > 0 ? (
            <Rows rows={directories} />
          ) : (
            <Text size="sm" c="dimmed">
              The agent does not report its directories.
            </Text>
          )}
          {!node.status.adopted && node.capabilities?.includes('logging') && (
            <Text size="sm">Kafka log files: {loggingLabel(node.status.logging)}</Text>
          )}
        </Section>
        <Section title="Host facts">
          {facts ? (
            <>
              <Rows rows={hostFactRows(facts, node.status.javaVersion)} />
              {facts.kafkaJars.length > 0 && (
                <Text size="xs" c="dimmed" style={{ overflowWrap: 'anywhere' }}>
                  Kafka jars: {facts.kafkaJars.join(', ')}
                </Text>
              )}
              <Text size="xs" c="dimmed">
                Read <RelativeTime value={facts.collectedMs} size="xs" />; the agent reads them again every five minutes.
              </Text>
            </>
          ) : (
            <Text size="sm" c="dimmed">
              Agents report host facts from version 0.5.0.
            </Text>
          )}
        </Section>
      </Stack>
    </Modal>
  );
}
