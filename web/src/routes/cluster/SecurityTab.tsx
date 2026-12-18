// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

import { Paper, Tabs } from '@mantine/core';
import { IconGauge, IconKey, IconLock } from '@tabler/icons-react';
import { useState } from 'react';

import { securityPanels } from '@ee';
import { usePermissions } from '../../hooks/usePermissions';
import { capabilityAvailability, securitySections, withRole } from '../../lib/capabilities';
import { useClusterContext } from './clusterContext';
import { TabNotAvailable } from './common';
import { AclsPanel } from './security/AclsPanel';
import { QuotasPanel } from './security/QuotasPanel';
import { ScramPanel } from './security/ScramPanel';

export default function SecurityTab() {
  const { clusterId, cluster, caps } = useClusterContext();
  const { user } = usePermissions();
  const sections = securitySections(caps);
  const panels = securityPanels.filter((p) => p.applies(cluster));
  const values: string[] = [...sections, ...panels.map((p) => p.value)];
  const [active, setActive] = useState<string | null>(values[0] ?? null);

  if (values.length === 0) return <TabNotAvailable what="Security management" />;
  const current = active && values.includes(active) ? active : values[0];

  return (
    <Paper withBorder radius="md" p="md">
      <Tabs value={current} onChange={setActive} keepMounted={false} variant="pills">
        <Tabs.List mb="md">
          {sections.includes('acls') && (
            <Tabs.Tab value="acls" leftSection={<IconLock size={16} />}>
              ACLs
            </Tabs.Tab>
          )}
          {sections.includes('scram') && (
            <Tabs.Tab value="scram" leftSection={<IconKey size={16} />}>
              SCRAM users
            </Tabs.Tab>
          )}
          {sections.includes('quotas') && (
            <Tabs.Tab value="quotas" leftSection={<IconGauge size={16} />}>
              Quotas
            </Tabs.Tab>
          )}
          {panels.map(({ value, label, icon: PanelIcon }) => (
            <Tabs.Tab key={value} value={value} leftSection={<PanelIcon size={16} />}>
              {label}
            </Tabs.Tab>
          ))}
        </Tabs.List>
        <Tabs.Panel value="acls">
          <AclsPanel clusterId={clusterId} editable={withRole(capabilityAvailability(caps, 'manageAcls'), user?.role)} />
        </Tabs.Panel>
        <Tabs.Panel value="scram">
          <ScramPanel clusterId={clusterId} editable={withRole(capabilityAvailability(caps, 'manageScram'), user?.role)} />
        </Tabs.Panel>
        <Tabs.Panel value="quotas">
          <QuotasPanel clusterId={clusterId} editable={withRole(capabilityAvailability(caps, 'manageQuotas'), user?.role)} />
        </Tabs.Panel>
        {panels.map(({ value, Component }) => (
          <Tabs.Panel key={value} value={value}>
            <Component clusterId={clusterId} />
          </Tabs.Panel>
        ))}
      </Tabs>
    </Paper>
  );
}
