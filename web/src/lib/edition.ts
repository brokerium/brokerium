// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0
//
// Exports of the edition module @ee: src/ee in Enterprise builds (VITE_EDITION=enterprise),
// src/ee-community otherwise. Both modules export dashboardEdition, enterpriseRoutes,
// navExtensions, clusterTabs, overviewColumns, topicActions, topicTabs, groupActions,
// brokersTabActions, planViews and useConfigCatalog with these types.

import type { ComponentType } from 'react';

import type { Edition, GroupDetail, OperationPlan } from '../api/types';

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

/** Shows the plan of an Enterprise operation type in the plan preview, above its details. */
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
