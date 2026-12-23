// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { Button, Group, Modal, Stack, Text } from '@mantine/core';
import { useQueryClient } from '@tanstack/react-query';
import { useState } from 'react';

import { errorMessage } from '../../api/errors';
import { usePlanner } from '../../components/operations/plannerContext';
import type { NewClusterHost } from '../../lib/edition';
import { type ClusterSecurityView, securityKeys, uploadSecurity } from '../api/security';
import { changeErrors, changeForm, changeParams, changeUpload, type NewClusterProvider, securityPlanError, usesTls } from './listeners';
import { NewClusterListenersSection } from './NewClusterListenersSection';

interface ChangeListenersModalProps {
  clusterId: string;
  provider: NewClusterProvider;
  view: ClusterSecurityView;
  /** Agent clusters: the nodes, whose listeners can bind to the addresses their agents report. */
  hosts: NewClusterHost[];
  onClose: () => void;
}

/**
 * The editor of the listeners and PLAIN users of a running cluster that Brokerium runs: it uploads
 * new passwords and opens the plan of change-listeners (ADR 0026).
 */
export function ChangeListenersModal({ clusterId, provider, view, hosts, onClose }: ChangeListenersModalProps) {
  const planner = usePlanner();
  const qc = useQueryClient();
  const [form, setForm] = useState(() => changeForm(view));
  const [refused, setRefused] = useState<string>();
  const [busy, setBusy] = useState(false);
  const errors = changeErrors(form, view, provider, hosts);

  const submit = async () => {
    setRefused(undefined);
    setBusy(true);
    try {
      const upload = changeUpload(form, view, hosts);
      if (upload) {
        await uploadSecurity(clusterId, upload);
        void qc.invalidateQueries({ queryKey: securityKeys.view(clusterId) });
      }
      if (await planner.planNamed('change-listeners', changeParams(form, view, hosts), { key: 'change-listeners' })) onClose();
    } catch (err) {
      setRefused(securityPlanError(err) ?? errorMessage(err));
    } finally {
      setBusy(false);
    }
  };

  return (
    <Modal opened onClose={onClose} title="Change listeners" size="xl">
      <Stack gap="sm">
        <Text size="sm">
          Brokerium moves the cluster in phases, each a rolling restart with health gates: it adds the new listeners next to the
          old ones, switches the inter-broker and controller listeners, moves its own connection and removes the old listeners.
          Clients outside Brokerium move to the new listeners between the first and the last phase.
        </Text>
        <NewClusterListenersSection
          provider={provider}
          hosts={hosts}
          form={form}
          errors={errors}
          refused={refused}
          onChange={setForm}
          running={{ users: view.security.users ?? [], certificatesFixed: usesTls(view.listeners) }}
        />
        <Group justify="flex-end">
          <Button variant="default" onClick={onClose}>
            Cancel
          </Button>
          <Button onClick={() => void submit()} loading={busy} disabled={Object.keys(errors).length > 0}>
            Plan the change
          </Button>
        </Group>
      </Stack>
    </Modal>
  );
}
