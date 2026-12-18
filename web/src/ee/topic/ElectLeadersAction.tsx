// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { IconRoute } from '@tabler/icons-react';

import { useTopicDetail } from '../../api/topics';
import { EnterpriseBadge } from '../../components/badges';
import { GatedButton } from '../../components/Gated';
import { usePlanner } from '../../components/operations/plannerContext';
import { useFeature } from '../../hooks/useFeature';
import type { Availability } from '../../lib/capabilities';
import { pluralize } from '../../lib/format';
import { CONFIGURATION } from '../features';

interface TopicProps {
  clusterId: string;
  topic: string;
}

/** Plans elect-leaders for one topic; the operation planner shows the plan before it starts. */
export function ElectLeadersAction({ clusterId, topic }: TopicProps) {
  const planner = usePlanner();
  const detail = useTopicDetail(clusterId, topic);
  const { availability: licensed } = useFeature(CONFIGURATION);
  const key = `elect-leaders-${topic}`;
  const elsewhere = (detail.data?.topic.partitions ?? []).filter(
    (p) => p.replicas.length > 0 && p.leader !== p.replicas[0],
  ).length;

  const availability = (): Availability => {
    if (!licensed.allowed) return licensed;
    const planned = planner.availability('elect-leaders');
    if (!planned.allowed) return planned;
    if (elsewhere === 0) return { allowed: false, reason: 'Every partition is led by its preferred replica' };
    return { allowed: true, reason: `${pluralize(elsewhere, 'partition')} led by a replica other than the preferred one` };
  };

  return (
    <GatedButton
      availability={availability()}
      variant="default"
      leftSection={<IconRoute size={16} />}
      rightSection={licensed.allowed ? undefined : <EnterpriseBadge size="xs" />}
      loading={planner.pendingKey === key}
      onClick={() => void planner.plan('elect-leaders', { topics: [topic] }, { key })}
    >
      Elect preferred leaders
    </GatedButton>
  );
}
