// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { Button, Checkbox, Group, Modal, Stack, Text } from '@mantine/core';
import { IconTransfer } from '@tabler/icons-react';
import { useState } from 'react';

import { useNodes } from '../../api/nodes';
import { EnterpriseBadge } from '../../components/badges';
import { GatedButton } from '../../components/Gated';
import { usePlanner } from '../../components/operations/plannerContext';
import { useFeature } from '../../hooks/useFeature';
import type { Availability } from '../../lib/capabilities';
import { pluralize } from '../../lib/format';
import { NODE_TAKEOVER } from '../features';
import { TAKEOVER_TYPE, adoptedNodes, takeoverAvailability } from './takeover';

/**
 * Plans takeover-nodes for the adopted nodes of a cluster, all of them or the chosen ones; the
 * operation planner shows the diff of every node and asks for the cluster name before it starts.
 */
export function TakeoverAction({ clusterId }: { clusterId: string }) {
  const planner = usePlanner();
  const nodes = useNodes(clusterId);
  const { availability: licensed } = useFeature(NODE_TAKEOVER);
  const [opened, setOpened] = useState(false);
  const [chosen, setChosen] = useState<string[]>([]);
  const adopted = adoptedNodes(nodes.data ?? [], clusterId);
  if (adopted.length === 0) return null;

  const availability = (): Availability => {
    if (!licensed.allowed) return licensed;
    const planned = planner.namedAvailability(TAKEOVER_TYPE);
    if (!planned.allowed) return planned;
    return { allowed: true, reason: `${pluralize(adopted.length, 'adopted node')} run with the configuration of their operator` };
  };
  const picked = adopted.filter((n) => chosen.includes(n.id));
  const ready = takeoverAvailability(availability(), picked);

  const start = async () => {
    const all = picked.length === adopted.length;
    const params = all ? {} : { nodeIds: picked.map((n) => n.kafkaNodeId) };
    if (await planner.planNamed(TAKEOVER_TYPE, params, { key: TAKEOVER_TYPE })) setOpened(false);
  };

  return (
    <>
      <GatedButton
        availability={availability()}
        variant="default"
        leftSection={<IconTransfer size={16} />}
        rightSection={licensed.allowed ? undefined : <EnterpriseBadge size="xs" />}
        onClick={() => {
          setChosen(adopted.map((n) => n.id));
          setOpened(true);
        }}
      >
        Take over nodes
      </GatedButton>
      <Modal opened={opened} onClose={() => setOpened(false)} title="Take over adopted nodes" size="lg">
        <Stack gap="sm">
          <Text size="sm">
            Brokerium imports the server.properties, the unit and the JVM options of each node, installs the same Kafka release into
            the directory of its agent and switches it from the operator&apos;s unit to brokerium-kafka.service, one node at a time
            behind health gates. The plan shows the rendered configuration next to the original before anything changes.
          </Text>
          <Checkbox.Group value={chosen} onChange={setChosen} label="Nodes">
            <Stack gap={6} mt={6}>
              {adopted.map((n) => (
                <Checkbox
                  key={n.id}
                  value={n.id}
                  label={`${n.name}: ${n.role} ${n.kafkaNodeId ?? ''}${n.capabilities.includes('takeover') ? '' : ' (agent without takeover)'}`}
                />
              ))}
            </Stack>
          </Checkbox.Group>
          <Group justify="flex-end">
            <Button variant="default" onClick={() => setOpened(false)}>
              Cancel
            </Button>
            <GatedButton availability={ready} loading={planner.pendingKey === TAKEOVER_TYPE} onClick={() => void start()}>
              Plan the takeover
            </GatedButton>
          </Group>
        </Stack>
      </Modal>
    </>
  );
}
