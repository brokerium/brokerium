// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { Alert, Badge, Button, Code, Group, Stack, Table, Text, Title } from '@mantine/core';
import { IconCertificate, IconDownload, IconRefresh } from '@tabler/icons-react';
import { useState } from 'react';
import { Link } from 'react-router';

import { useCluster } from '../../api/clusters';
import { useNodes } from '../../api/nodes';
import { EnterpriseBadge } from '../../components/badges';
import { GatedButton } from '../../components/Gated';
import { usePlanner } from '../../components/operations/plannerContext';
import { PageLoader, QueryError } from '../../components/QueryState';
import { notifySuccess } from '../../components/notify';
import { useFeature } from '../../hooks/useFeature';
import { usePermissions } from '../../hooks/usePermissions';
import { withRole } from '../../lib/capabilities';
import { formatDateTime } from '../../lib/format';
import { type CertificateStatus, type ClusterSecurityView, caCertificateUrl, useClusterSecurity, useRenewCertificates } from '../api/security';
import { SECURITY } from '../features';
import { ChangeListenersModal } from './ChangeListenersModal';
import { expiryBadge } from './listeners';
import { ListenersTable } from './ListenersTable';

function Expiry({ notAfter }: { notAfter: string }) {
  const { label, color } = expiryBadge(notAfter);
  return (
    <Group gap="xs" wrap="nowrap">
      <Text size="sm">{formatDateTime(notAfter)}</Text>
      <Badge size="sm" variant="light" color={color}>
        {label}
      </Badge>
    </Group>
  );
}

function CertificateRow({ cert }: { cert: CertificateStatus }) {
  return (
    <Table.Tr>
      <Table.Td>
        <Text size="sm">{cert.node}</Text>
        {cert.nodeId !== null && (
          <Text size="xs" c="dimmed">
            node {cert.nodeId}
          </Text>
        )}
      </Table.Td>
      <Table.Td>
        <Text size="xs" ff="monospace" style={{ wordBreak: 'break-all' }}>
          {cert.names.join(', ')}
        </Text>
      </Table.Td>
      <Table.Td>
        <Expiry notAfter={cert.notAfter} />
      </Table.Td>
      <Table.Td>
        {cert.uploaded ? (
          <Badge size="sm" variant="light" color="gray">
            uploaded
          </Badge>
        ) : (
          <Text size="sm">{cert.renewAt ? formatDateTime(cert.renewAt) : '—'}</Text>
        )}
        {cert.reloadPending && (
          <Badge size="sm" variant="light" color="yellow" ml="xs">
            not loaded yet
          </Badge>
        )}
      </Table.Td>
    </Table.Tr>
  );
}

function SecurityDetails({ clusterId, view }: { clusterId: string; view: ClusterSecurityView }) {
  const { user } = usePermissions();
  const renew = useRenewCertificates(clusterId);
  const nodes = useNodes(clusterId, 60_000);
  const ls = view.listeners;
  const bind = Object.entries(ls.bind ?? {});
  const nodeName = (id: string) => nodes.data?.find((n) => n.id === id)?.name ?? id;
  const reg = view.registration;
  const renewable = view.certificates.some((c) => !c.uploaded) || view.ca?.issues === true;
  const planner = usePlanner();
  const provider = useCluster(clusterId).data?.cluster.provider;
  const [editing, setEditing] = useState(false);
  const transition = ls.transition;
  const hosts =
    provider === 'agent'
      ? (nodes.data ?? []).flatMap((n) => (n.role ? [{ node: n.id, name: n.name, role: n.role, addresses: n.hostFacts?.addresses ?? [] }] : []))
      : [];

  return (
    <Stack gap="lg">
      <Stack gap="xs">
        <Group justify="space-between" gap="xs">
          <Group gap="xs">
            <Title order={5}>Listeners</Title>
            {!view.custom && (
              <Badge size="sm" variant="light" color="gray">
                Apache Kafka defaults
              </Badge>
            )}
            {transition && (
              <Badge size="sm" variant="light" color="yellow">
                change-listeners stopped after phase {transition.phase}
                {transition.partial ? ', before every node restarted' : ''}
              </Badge>
            )}
          </Group>
          {(provider === 'docker' || provider === 'agent') && (
            <GatedButton
              availability={planner.namedAvailability('change-listeners')}
              size="xs"
              variant="light"
              onClick={() => setEditing(true)}
            >
              Change listeners
            </GatedButton>
          )}
        </Group>
        <ListenersTable listeners={ls} registration={reg.listener} />
        {bind.length > 0 && (
          <Text size="sm">
            Bind addresses:{' '}
            {bind.map(([node, address], i) => (
              <span key={node}>
                {i > 0 && ', '}
                {nodeName(node)} <Code>{address}</Code>
              </span>
            ))}
            ; the other nodes bind to all addresses.
          </Text>
        )}
        {transition?.leaving?.length ? (
          <Text size="sm">
            The cluster keeps <Code>{transition.leaving.join(', ')}</Code> until change-listeners removes them; clients outside
            Brokerium move to the new listeners first.
          </Text>
        ) : null}
        {view.pendingUsers.length > 0 && (
          <Text size="sm">
            New passwords of <Code>{view.pendingUsers.join(', ')}</Code> reach the nodes with change-listeners.
          </Text>
        )}
        <Text size="sm">
          Brokerium connects on <Code>{reg.listener}</Code> with {reg.protocol}
          {reg.saslMechanism ? ` ${reg.saslMechanism} as ${reg.username ?? 'brokerium-admin'}` : ''}:{' '}
          <Code>{reg.bootstrapServers.join(',') || '—'}</Code>
        </Text>
      </Stack>
      {editing && (provider === 'docker' || provider === 'agent') && (
        <ChangeListenersModal clusterId={clusterId} provider={provider} view={view} hosts={hosts} onClose={() => setEditing(false)} />
      )}

      {view.ca ? (
        <Stack gap="xs">
          <Group justify="space-between" gap="xs">
            <Title order={5}>Certificates</Title>
            <Group gap="xs">
              <Button
                component="a"
                href={caCertificateUrl(clusterId)}
                download
                size="xs"
                variant="default"
                leftSection={<IconDownload size={14} />}
              >
                CA certificate
              </Button>
              {renewable && (
                <GatedButton
                  availability={withRole({ allowed: true }, user?.role)}
                  size="xs"
                  variant="light"
                  leftSection={<IconRefresh size={14} />}
                  loading={renew.isPending}
                  onClick={() =>
                    renew.mutate(undefined, {
                      onSuccess: ({ renewals }) => {
                        const failed = renewals.filter((r) => r.error);
                        if (failed.length === 0) notifySuccess('Certificates renewed', `${renewals.length} renewed and loaded`);
                      },
                    })
                  }
                >
                  Renew now
                </GatedButton>
              )}
            </Group>
          </Group>
          <Group gap="xs">
            <IconCertificate size={16} />
            <Text size="sm">
              CA <Code>{view.ca.subject}</Code>
              {view.ca.issues ? ', which Brokerium issues the certificates with,' : ''} expires
            </Text>
            <Expiry notAfter={view.ca.notAfter} />
          </Group>
          <Text size="xs" c="dimmed">
            Clients that connect with TLS trust the CA certificate. Brokerium renews the certificates it issued 30 days before
            they expire and the nodes load them without a restart; uploaded certificates are replaced through the API.
          </Text>
          {renew.data?.renewals.some((r) => r.error) && (
            <Alert color="red" variant="light" title="Some certificates were not renewed or loaded">
              {renew.data.renewals
                .filter((r) => r.error)
                .map((r) => `${r.node}: ${r.error}`)
                .join('; ')}
            </Alert>
          )}
          {view.certificates.length > 0 && (
            <Table.ScrollContainer minWidth={620}>
              <Table striped withTableBorder verticalSpacing={6}>
                <Table.Thead>
                  <Table.Tr>
                    <Table.Th>Node</Table.Th>
                    <Table.Th>Names</Table.Th>
                    <Table.Th>Expires</Table.Th>
                    <Table.Th>Renewal</Table.Th>
                  </Table.Tr>
                </Table.Thead>
                <Table.Tbody>
                  {view.certificates.map((c) => (
                    <CertificateRow key={c.node} cert={c} />
                  ))}
                </Table.Tbody>
              </Table>
            </Table.ScrollContainer>
          )}
        </Stack>
      ) : (
        <Text size="sm" c="dimmed">
          No listener has TLS, so the nodes have no certificates.
        </Text>
      )}

      {view.uploadedUsers.length > 0 && (
        <Text size="sm">
          SASL users created with the cluster: <Code>{view.uploadedUsers.join(', ')}</Code>
        </Text>
      )}
    </Stack>
  );
}

/** The listeners, the connection of Brokerium and the certificates of a cluster that Brokerium runs (ADR 0026). */
export function ListenersPanel({ clusterId }: { clusterId: string }) {
  const { availability } = useFeature(SECURITY);
  const query = useClusterSecurity(clusterId, availability.allowed);
  if (!availability.allowed) {
    return (
      <Alert
        title={
          <Group gap="xs">
            Listeners and certificates <EnterpriseBadge size="xs" />
          </Group>
        }
      >
        <Text size="sm">
          {availability.reason}. See <Link to="/license">License</Link> for the features of Brokerium Enterprise.
        </Text>
      </Alert>
    );
  }
  if (query.isPending) return <PageLoader label="Loading the listeners" />;
  if (!query.data) {
    return <QueryError error={query.error} title="Could not load the listeners" onRetry={() => void query.refetch()} />;
  }
  return <SecurityDetails clusterId={clusterId} view={query.data} />;
}
