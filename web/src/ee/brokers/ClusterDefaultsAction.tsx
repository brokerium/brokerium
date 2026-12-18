// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { Alert, Code, Drawer, List, Stack, Text } from '@mantine/core';
import { IconAdjustmentsHorizontal, IconAlertTriangle } from '@tabler/icons-react';
import { useState } from 'react';

import type { ConfigPatch } from '../../api/clusters';
import { EnterpriseBadge } from '../../components/badges';
import { ConfigTable } from '../../components/ConfigTable';
import { confirmAction } from '../../components/confirm';
import { GatedButton } from '../../components/Gated';
import { notifySuccess } from '../../components/notify';
import { PageLoader, QueryError } from '../../components/QueryState';
import { useFeature } from '../../hooks/useFeature';
import { usePermissions } from '../../hooks/usePermissions';
import { capabilityAvailability, withRole } from '../../lib/capabilities';
import { useClusterContext } from '../../routes/cluster/clusterContext';
import { CLUSTER_DEFAULT_SOURCE, type KeyChange, useAlterBrokerDefaults, useBrokerDefaults } from '../api/brokerDefaults';
import { CONFIGURATION } from '../features';

export function ClusterDefaultsAction({ clusterId }: { clusterId: string }) {
  const { availability: licensed } = useFeature(CONFIGURATION);
  const [opened, setOpened] = useState(false);
  return (
    <>
      <GatedButton
        availability={licensed}
        variant="default"
        leftSection={<IconAdjustmentsHorizontal size={16} />}
        rightSection={licensed.allowed ? undefined : <EnterpriseBadge size="xs" />}
        onClick={() => setOpened(true)}
      >
        Cluster defaults
      </GatedButton>
      <ClusterDefaultsDrawer clusterId={clusterId} opened={opened} onClose={() => setOpened(false)} />
    </>
  );
}

function valueText(change: KeyChange, value: string | null): string {
  if (value === null) return 'not set';
  return change.sensitive ? 'hidden' : value || '(empty)';
}

function ChangeSummary({ changes }: { changes: KeyChange[] }) {
  const unknown = changes.filter((c) => c.unknown && c.to !== null);
  return (
    <Stack gap="sm">
      <Text size="sm">
        Kafka accepted the change. Every broker without a value of its own uses the new cluster-wide value right away.
      </Text>
      <List size="sm" spacing={4}>
        {changes.map((c) => (
          <List.Item key={c.name}>
            <Code>{c.name}</Code>: {valueText(c, c.from)} → {valueText(c, c.to)}
          </List.Item>
        ))}
      </List>
      {unknown.length > 0 && (
        <Alert color="yellow" icon={<IconAlertTriangle size={18} />} variant="light">
          The brokers do not list {unknown.map((c) => c.name).join(', ')}. Kafka stores the value anyway, but only a plugin
          that reads the key gives it an effect: check the name.
        </Alert>
      )}
    </Stack>
  );
}

function ClusterDefaultsDrawer({ clusterId, opened, onClose }: { clusterId: string; opened: boolean; onClose: () => void }) {
  const { caps } = useClusterContext();
  const { user } = usePermissions();
  const defaults = useBrokerDefaults(clusterId, opened);
  const alter = useAlterBrokerDefaults(clusterId);
  const editable = withRole(capabilityAvailability(caps, 'manageConfigs'), user?.role);

  const patch = async (change: ConfigPatch) => {
    const checked = await alter.mutateAsync({ ...change, dryRun: true });
    if (Object.keys(change.set).length > 0) {
      const ok = await confirmAction({
        title: 'Change the cluster defaults',
        message: <ChangeSummary changes={checked.changes} />,
        confirmLabel: 'Apply to the cluster',
        danger: false,
      });
      if (!ok) return;
    }
    await alter.mutateAsync({ ...change, dryRun: false });
    notifySuccess('Cluster defaults updated', checked.changes.map((c) => c.name).join(', '));
  };

  return (
    <Drawer opened={opened} onClose={onClose} position="right" size="xl" title={<Text fw={700}>Cluster defaults</Text>}>
      <Stack>
        <Text size="sm" c="dimmed">
          Cluster-wide dynamic broker configs (source &quot;dynamic default broker&quot;) apply to every broker without a
          per-broker value and take effect without a restart. Kafka validates each change before it is applied. Only keys
          that brokers can change while they run are listed
          {defaults.data ? `; the others show the value of broker ${defaults.data.broker}` : ''}.
        </Text>
        {defaults.isPending && <PageLoader />}
        {defaults.error && <QueryError error={defaults.error} onRetry={() => void defaults.refetch()} />}
        {defaults.data && (
          <ConfigTable
            clusterId={clusterId}
            scope="broker"
            configs={defaults.data.configs}
            overrideSource={CLUSTER_DEFAULT_SOURCE}
            editable={editable}
            saving={alter.isPending}
            subject="the cluster"
            onPatch={patch}
          />
        )}
      </Stack>
    </Drawer>
  );
}
