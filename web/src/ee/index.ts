// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { IconChartLine, IconStethoscope } from '@tabler/icons-react';
import type { RouteObject } from 'react-router';

import type {
  ClusterTabExtension,
  DashboardEdition,
  NavExtension,
  OverviewColumn,
  TopicAction,
  TopicTab,
  UpgradeSection,
} from '../lib/edition';
import { MESSAGE_TOOLS, MONITORING, NODE_TAKEOVER, PROBLEMS } from './features';
import { ProblemCountsCell } from './problems/ProblemCountsCell';
import { CopyMessagesAction } from './topic/CopyMessagesAction';
import { DeleteRecordsAction } from './topic/DeleteRecordsAction';
import { SearchPanel } from './topic/SearchPanel';
import { UpgradeHints } from './upgrades/UpgradeHints';

export const ENTERPRISE_MARKER = 'brokerium-enterprise-dashboard-7c41e9';

export const dashboardEdition: DashboardEdition = { edition: 'enterprise', marker: ENTERPRISE_MARKER };

/** Pages of Enterprise features, inside the signed-in layout. */
export const enterpriseRoutes: RouteObject[] = [
  { path: 'monitoring', lazy: { Component: async () => (await import('./monitoring/MonitoringSettingsPage')).default } },
];

export const navExtensions: NavExtension[] = [
  { feature: MONITORING, to: '/monitoring', label: 'Monitoring', icon: IconChartLine, adminOnly: true },
];

export const clusterTabs: ClusterTabExtension[] = [
  { feature: MONITORING, value: 'monitoring', label: 'Monitoring', icon: IconChartLine, load: () => import('./monitoring/MonitoringTab') },
  {
    feature: PROBLEMS,
    value: 'problems',
    label: 'Problems',
    icon: IconStethoscope,
    load: () => import('./problems/ProblemsTab'),
  },
];

export const overviewColumns: OverviewColumn[] = [{ feature: PROBLEMS, header: 'Problems', Cell: ProblemCountsCell }];

export const topicActions: TopicAction[] = [
  { feature: MESSAGE_TOOLS, label: 'Copy messages', Component: CopyMessagesAction },
  { feature: MESSAGE_TOOLS, label: 'Delete records', Component: DeleteRecordsAction },
];

export const topicTabs: TopicTab[] = [{ feature: MESSAGE_TOOLS, value: 'search', label: 'Search', Component: SearchPanel }];

export const upgradeSections: UpgradeSection[] = [{ feature: NODE_TAKEOVER, Component: UpgradeHints }];
