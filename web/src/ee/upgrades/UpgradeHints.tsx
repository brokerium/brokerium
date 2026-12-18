// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { Alert, Badge, Group, List, Stack, Text, Timeline } from '@mantine/core';
import { IconAlertTriangle, IconArrowBigUpLines, IconListCheck } from '@tabler/icons-react';
import { Link } from 'react-router';

import { EnterpriseBadge } from '../../components/badges';
import { GatedButton } from '../../components/Gated';
import { usePlanner } from '../../components/operations/plannerContext';
import { PageLoader, QueryError } from '../../components/QueryState';
import { useFeature } from '../../hooks/useFeature';
import { Section } from '../../routes/cluster/common';
import { type UpgradeHint, useUpgradeHints } from '../api/upgradeHints';
import { NODE_TAKEOVER } from '../features';
import { hintLabel, hintPlanKey, nextHint } from './hints';

const description = 'The next releases to upgrade to, in order, with the reasons for each.';

function HintItem({ hint, next }: { hint: UpgradeHint; next: boolean }) {
  const planner = usePlanner();
  return (
    <Stack gap={6}>
      <List size="sm" spacing={2}>
        {hint.why.map((w) => (
          <List.Item key={w}>{w}</List.Item>
        ))}
      </List>
      {hint.warnings.length > 0 && (
        <Alert color="orange" variant="light" p="xs" icon={<IconAlertTriangle size={16} />}>
          <List size="sm" spacing={2}>
            {hint.warnings.map((w) => (
              <List.Item key={w}>{w}</List.Item>
            ))}
          </List>
        </Alert>
      )}
      {hint.blocked && (
        <Alert color="gray" variant="light" p="xs" icon={<IconListCheck size={16} />} title="First">
          <List size="sm" spacing={2}>
            {hint.todo.map((t) => (
              <List.Item key={t}>{t}</List.Item>
            ))}
          </List>
        </Alert>
      )}
      <Group>
        <GatedButton
          size="xs"
          variant={next ? 'filled' : 'default'}
          availability={planner.availability('rolling-upgrade')}
          disabled={hint.blocked}
          leftSection={<IconArrowBigUpLines size={14} />}
          loading={planner.pendingKey === hintPlanKey(hint)}
          onClick={() => void planner.plan('rolling-upgrade', { version: hint.version }, { key: hintPlanKey(hint) })}
        >
          Plan upgrade to {hint.version}
        </GatedButton>
      </Group>
    </Stack>
  );
}

/** The upgrade hints of a cluster on its Upgrade tab (feature node-takeover). */
export function UpgradeHints({ clusterId }: { clusterId: string }) {
  const { availability } = useFeature(NODE_TAKEOVER);
  const hints = useUpgradeHints(clusterId, availability.allowed);
  const title = 'Upgrade hints';

  if (!availability.allowed) {
    return (
      <Section
        title={
          <Group gap="xs">
            {title} <EnterpriseBadge size="xs" />
          </Group>
        }
        description={description}
      >
        <Text size="sm">
          {availability.reason}. The hints propose the latest patch of the running line and then the latest Kafka 4.x
          release, with the Java runtimes of the hosts and the known defects. See <Link to="/license">License</Link> for
          the features of Brokerium Enterprise.
        </Text>
      </Section>
    );
  }
  if (hints.isPending) {
    return (
      <Section title={title} description={description}>
        <PageLoader label="Checking the releases" />
      </Section>
    );
  }
  if (!hints.data) {
    return (
      <Section title={title} description={description}>
        <QueryError error={hints.error} title="Could not load the upgrade hints" onRetry={() => void hints.refetch()} />
      </Section>
    );
  }

  const list = hints.data.hints;
  const next = nextHint(list);
  return (
    <Section title={title} description={description}>
      {list.length === 0 ? (
        <Text size="sm" c="dimmed">
          {hints.data.note ?? 'No hints.'}
        </Text>
      ) : (
        <Timeline active={next} bulletSize={22} lineWidth={2}>
          {list.map((hint, i) => (
            <Timeline.Item
              key={`${hint.kind}-${hint.version}`}
              title={
                <Group gap="xs">
                  <Text fw={600} ff="monospace">
                    {hint.version}
                  </Text>
                  <Badge size="sm" variant="light" color={hint.kind === 'patch' ? 'teal' : 'blue'}>
                    {hintLabel(hint.kind)}
                  </Badge>
                  {i === next && (
                    <Badge size="sm" variant="filled">
                      next
                    </Badge>
                  )}
                  {hint.blocked && (
                    <Badge size="sm" variant="outline" color="gray">
                      not yet
                    </Badge>
                  )}
                </Group>
              }
            >
              <HintItem hint={hint} next={i === next} />
            </Timeline.Item>
          ))}
        </Timeline>
      )}
    </Section>
  );
}
