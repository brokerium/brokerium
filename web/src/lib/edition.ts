// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0
//
// Exports of the edition module @ee: src/ee in Enterprise builds (VITE_EDITION=enterprise),
// src/ee-community otherwise. Both modules export dashboardEdition, enterpriseRoutes,
// navExtensions, clusterTabs, overviewColumns, topicActions, topicTabs, groupActions,
// brokersTabActions, securityPanels, planViews, useConfigCatalog, useNewClusterSettings and
// useHostPathSettings with these types.

import type { ComponentType, ReactNode } from 'react';

import type { Cluster, Edition, GroupDetail, HostPaths, NodeRole, OperationParams, OperationPlan } from '../api/types';

/** The edition the dashboard was built for. */
export interface DashboardEdition {
  edition: Edition;
  /** Text that only Enterprise bundles contain; scripts/check-edition.mjs looks for it. */
  marker?: string;
}

/** A page of an Enterprise feature in the sidebar; its route is one of enterpriseRoutes. */
export interface NavExtension {
  /** Id of the Enterprise feature that the license must cover. */
  feature: string;
  to: string;
  label: string;
  icon: ComponentType<{ size?: number; stroke?: number }>;
  adminOnly?: boolean;
}

/** A tab of an Enterprise feature on the cluster page, shown after the Overview tab. */
export interface ClusterTabExtension {
  /** Id of the Enterprise feature that the license must cover. */
  feature: string;
  /** Path segment of the tab below /clusters/:clusterId. */
  value: string;
  label: string;
  icon: ComponentType<{ size?: number }>;
  /** Loads the page of the tab; it reads the cluster from the cluster context. */
  load: () => Promise<{ default: ComponentType }>;
}

/** A column of an Enterprise feature in the cluster table of the overview page, before Top issue. */
export interface OverviewColumn {
  /** Id of the Enterprise feature that the license must cover. */
  feature: string;
  header: string;
  Cell: ComponentType<{ clusterId: string }>;
}

/** A tool of an Enterprise feature on the topic page. */
export interface TopicAction {
  /** Id of the Enterprise feature that the license must cover. */
  feature: string;
  label: string;
  Component: ComponentType<{ clusterId: string; topic: string }>;
}

/** A tab of an Enterprise feature on the topic page. */
export interface TopicTab {
  /** Id of the Enterprise feature that the license must cover. */
  feature: string;
  value: string;
  label: string;
  Component: ComponentType<{ clusterId: string; topic: string; partitionCount: number }>;
}

/** A tool of an Enterprise feature on the consumer group page, next to Delete group. */
export interface GroupAction {
  /** Id of the Enterprise feature that the license must cover. */
  feature: string;
  label: string;
  Component: ComponentType<{ clusterId: string; group: GroupDetail }>;
}

/** A tool of an Enterprise feature on the Brokers tab of a cluster, next to Add broker. */
export interface BrokersTabAction {
  /** Id of the Enterprise feature that the license must cover. */
  feature: string;
  label: string;
  Component: ComponentType<{ clusterId: string }>;
}

/** A panel of an Enterprise feature in the Security tab of a cluster, after the panels of Community. */
export interface SecurityPanel {
  /** Id of the Enterprise feature that the license must cover. */
  feature: string;
  value: string;
  label: string;
  icon: ComponentType<{ size?: number }>;
  /** Whether the panel belongs to the Security tab of a cluster. */
  applies: (cluster: Cluster) => boolean;
  Component: ComponentType<{ clusterId: string }>;
}

/** Shows the plan of an Enterprise operation type in the plan preview, above its details; every view of the type is shown. */
export interface PlanView {
  /** The operation type. */
  type: string;
  Component: ComponentType<{ plan: OperationPlan }>;
}

/** What the catalog of the Kafka release of a cluster tells about a configuration key. */
export interface ConfigKeyInfo {
  /** The default of the release; null for keys without one. */
  default: string | null;
  documentation: string;
  /** Changes only in server.properties and takes effect when the broker restarts. */
  readOnly: boolean;
}

export type ConfigScope = 'broker' | 'topic';

/**
 * Hook of the configuration tables of brokers and topics: the keys of the catalog of the cluster,
 * or undefined while it loads and in editions or licenses without the feature. Every render of a
 * table calls it.
 */
export type UseConfigCatalog = (clusterId: string, scope: ConfigScope) => ReadonlyMap<string, ConfigKeyInfo> | undefined;

/** A host that the form that creates an agent cluster chose for a node. */
export interface NewClusterHost {
  /** Id of the agent node. */
  node: string;
  name: string;
  role: NodeRole;
  /** The addresses that its agent reports, which listeners can bind to besides 0.0.0.0. */
  addresses: string[];
}

/** The cluster that a creation form plans, as the settings of Enterprise features in the form see it. */
export interface NewClusterShape {
  provider: 'docker' | 'agent';
  /** The Kafka version of the form; null while the form has no version that new clusters run. */
  version: string | null;
  /** Brokers and combined nodes; 0 while the form has none. */
  brokers: number;
  /** Agent clusters: the chosen hosts in the order of the form. */
  hosts?: NewClusterHost[];
}

/** The parameters of bootstrap-cluster that Enterprise features set. */
export type NewClusterParams = Pick<
  OperationParams['bootstrap-cluster'],
  'configuration' | 'kafkaClusterId' | 'listeners' | 'security'
>;

/** What Enterprise features add to the forms that create Docker and agent clusters. */
export interface NewClusterSettings {
  /** Shown after the fields of the form; null without such features. */
  section: ReactNode;
  params: NewClusterParams;
  /** Why the cluster cannot be planned with these settings; undefined when it can. */
  error?: string;
  /** Shows the values that the server refused when planning failed. */
  planFailed: (error: unknown) => void;
  /** Uploads what the parameters refer to, such as passwords, for the registered cluster before it is planned. */
  prepare?: (clusterId: string) => Promise<void>;
  /** Whether a client listener of the new cluster authenticates its clients; the forms warn when none does. */
  authenticates?: boolean;
}

/** Hook of the forms that create Docker and agent clusters; every render of a form calls it. */
export type UseNewClusterSettings = (cluster: NewClusterShape) => NewClusterSettings;

/** What Enterprise features add to the dialog that creates the join token of a new host. */
export interface HostPathSettings {
  /** Shown after the fields of the dialog; null without such features. */
  section: ReactNode;
  /** The Kafka directories of the install command; undefined keeps the defaults of the install script. */
  paths?: HostPaths;
  /** Shows why the server refused the directories. */
  requestFailed: (error: unknown) => void;
}

/** Hook of the dialog that adds a host; every render of the dialog calls it. */
export type UseHostPathSettings = () => HostPathSettings;
