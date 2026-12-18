// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { Code, Stack, Text, Title } from '@mantine/core';

import type { CertificateSource, OperationPlan } from '../../api/types';
import { planListeners } from './listeners';
import { ListenersTable } from './ListenersTable';

const CERTIFICATES: Record<CertificateSource, string> = {
  brokerium: 'issued by the Kafka CA of Brokerium, which renews them',
  ca: 'issued by your CA, which Brokerium renews them with',
  nodes: 'the certificates you uploaded for the nodes',
};

/** The listeners of your choice that a plan of bootstrap-cluster starts the nodes with. */
export function NewClusterListenersPlanView({ plan }: { plan: OperationPlan }) {
  const planned = planListeners(plan);
  if (!planned) return null;
  const { listeners, registration, certificates, users, allowEveryoneIfNoAcl } = planned;
  const registered = listeners.clients.find((l) => registration?.startsWith(`${l.name} `))?.name;
  return (
    <Stack gap="xs">
      <Title order={5}>Listeners</Title>
      <ListenersTable listeners={listeners} registration={registered} />
      {registration && (
        <Text size="sm">
          Once the cluster runs, Brokerium connects on <Code>{registration}</Code>.
        </Text>
      )}
      {certificates && <Text size="sm">Certificates: {CERTIFICATES[certificates]}.</Text>}
      {users.length > 0 && (
        <Text size="sm">
          SASL users besides those of Brokerium: <Code>{users.join(', ')}</Code>
        </Text>
      )}
      {allowEveryoneIfNoAcl !== undefined && (
        <Text size="sm">
          <Code>allow.everyone.if.no.acl.found={String(allowEveryoneIfNoAcl)}</Code>
        </Text>
      )}
    </Stack>
  );
}
