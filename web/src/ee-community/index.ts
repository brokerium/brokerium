// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0
//
// The edition module of Community builds: the exports of src/ee without Enterprise features.

import type { RouteObject } from 'react-router';

import type {
  BrokersTabAction,
  ClusterTabExtension,
  DashboardEdition,
  GroupAction,
  HostPathSettings,
  NavExtension,
  NewClusterSettings,
  OverviewColumn,
  PlanView,
  SecurityPanel,
  TopicAction,
  TopicTab,
  UseConfigCatalog,
  UseHostPathSettings,
  UseNewClusterSettings,
} from '../lib/edition';

export const dashboardEdition: DashboardEdition = { edition: 'community' };

export const enterpriseRoutes: RouteObject[] = [];

export const navExtensions: NavExtension[] = [];

export const clusterTabs: ClusterTabExtension[] = [];

export const overviewColumns: OverviewColumn[] = [];

export const topicActions: TopicAction[] = [];

export const topicTabs: TopicTab[] = [];

export const groupActions: GroupAction[] = [];

export const brokersTabActions: BrokersTabAction[] = [];

export const securityPanels: SecurityPanel[] = [];

export const planViews: PlanView[] = [];

export const useConfigCatalog: UseConfigCatalog = () => undefined;

const noNewClusterSettings: NewClusterSettings = { section: null, params: {}, planFailed: () => undefined };

export const useNewClusterSettings: UseNewClusterSettings = () => noNewClusterSettings;

const noHostPathSettings: HostPathSettings = { section: null, requestFailed: () => undefined };

export const useHostPathSettings: UseHostPathSettings = () => noHostPathSettings;
