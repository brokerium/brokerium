// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';

import { api } from '../../api/client';
import { clusterPath } from '../../api/clusters';
import type { ListenerProtocol, ListenerSecurity, Listeners } from '../../api/types';

/** The connection of Brokerium to a cluster. */
export interface SecurityRegistration {
  listener: string;
  bootstrapServers: string[];
  protocol: ListenerProtocol;
  saslMechanism?: string;
  username?: string;
}

/** The CA that the TLS listeners of a cluster trust. */
export interface ClusterCA {
  subject: string;
  notAfter: string;
  /** Whether Brokerium issues certificates with it. */
  issues: boolean;
}

/** The certificate of the listeners of a node. */
export interface CertificateStatus {
  node: string;
  nodeId: number | null;
  subject: string;
  names: string[];
  notAfter: string;
  /** When Brokerium renews it; null for uploaded certificates. */
  renewAt: string | null;
  uploaded: boolean;
  /** The node has not loaded it yet. */
  reloadPending: boolean;
}

/** GET /clusters/{id}/security: the listeners, the connection and the certificates of a cluster Brokerium runs (ADR 0026). */
export interface ClusterSecurityView {
  /** Whether the listeners were chosen when the cluster was created. */
  custom: boolean;
  listeners: Listeners;
  security: ListenerSecurity;
  registration: SecurityRegistration;
  ca: ClusterCA | null;
  certificates: CertificateStatus[];
  uploadedUsers: string[];
  /** PLAIN users of a running cluster whose uploaded passwords the nodes get with change-listeners. */
  pendingUsers: string[];
}

export interface PEMPair {
  certificatePem: string;
  keyPem?: string;
}

/**
 * PUT /clusters/{id}/security/uploads: what security of bootstrap-cluster refers to, or for a running
 * cluster the passwords of its PLAIN users that change-listeners gives the nodes.
 */
export interface SecurityUpload {
  users?: { name: string; password: string }[];
  /** With keyPem the CA that issues the certificates, without it the CA certificates of uploaded node certificates. */
  ca?: PEMPair;
  nodeCertificates?: (PEMPair & { node: string })[];
}

/** What renewing the certificate of a node did; Brokerium names its own client certificate. */
export interface CertificateRenewal {
  node: string;
  notAfter: string;
  renewed: boolean;
  loaded: boolean;
  error?: string;
}

export const securityKeys = {
  view: (clusterId: string) => ['clusters', clusterId, 'security'] as const,
};

const path = (clusterId: string, suffix = '') => clusterPath(clusterId, `/security${suffix}`);

/** The address of the CA certificate of a cluster, a download for the truststores of its clients. */
export function caCertificateUrl(clusterId: string): string {
  return `/api/v1${path(clusterId, '/ca.pem')}`;
}

export function useClusterSecurity(clusterId: string, enabled: boolean) {
  return useQuery({
    queryKey: securityKeys.view(clusterId),
    queryFn: () => api.get<ClusterSecurityView>(path(clusterId)),
    enabled,
    meta: { silent: true },
  });
}

/** Uploads passwords, a CA or certificates of nodes for a cluster. */
export function uploadSecurity(clusterId: string, upload: SecurityUpload): Promise<ClusterSecurityView> {
  return api.put<ClusterSecurityView>(path(clusterId, '/uploads'), upload);
}

/** Renews the certificates of a cluster now; the nodes load them without a restart. */
export function useRenewCertificates(clusterId: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: () => api.post<{ renewals: CertificateRenewal[] }>(path(clusterId, '/renew')),
    onSettled: () => void qc.invalidateQueries({ queryKey: securityKeys.view(clusterId) }),
    meta: { errorTitle: 'Could not renew the certificates' },
  });
}
