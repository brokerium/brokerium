// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { IconAdjustmentsHorizontal } from '@tabler/icons-react';
import type { RouteObject } from 'react-router';

import type {
  ClusterTabExtension,
  DashboardEdition,
  NavExtension,
  OverviewColumn,
  PlanView,
  TopicAction,
  TopicTab,
} from '../lib/edition';
import { ConfigurationPlanView } from './configuration/ConfigurationPlanView';
import { CONFIGURATION, MESSAGE_TOOLS } from './features';
import { CopyMessagesAction } from './topic/CopyMessagesAction';
import { DeleteRecordsAction } from './topic/DeleteRecordsAction';
import { SearchPanel } from './topic/SearchPanel';

export { useConfigCatalog } from './configuration/useConfigCatalog';

export const ENTERPRISE_MARKER = 'brokerium-enterprise-dashboard-7c41e9';

export const dashboardEdition: DashboardEdition = { edition: 'enterprise', marker: ENTERPRISE_MARKER };

/** Pages of Enterprise features, inside the signed-in layout. */
export const enterpriseRoutes: RouteObject[] = [];

export const navExtensions: NavExtension[] = [];

export const clusterTabs: ClusterTabExtension[] = [
  {
    feature: CONFIGURATION,
    value: 'configuration',
    label: 'Configuration',
    icon: IconAdjustmentsHorizontal,
    load: () => import('./configuration/ConfigurationTab'),
  },
];

export const overviewColumns: OverviewColumn[] = [];

export const topicActions: TopicAction[] = [
  { feature: MESSAGE_TOOLS, label: 'Copy messages', Component: CopyMessagesAction },
  { feature: MESSAGE_TOOLS, label: 'Delete records', Component: DeleteRecordsAction },
];

export const topicTabs: TopicTab[] = [{ feature: MESSAGE_TOOLS, value: 'search', label: 'Search', Component: SearchPanel }];

export const planViews: PlanView[] = [{ type: 'apply-configuration', Component: ConfigurationPlanView }];
