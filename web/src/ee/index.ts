// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { IconAdjustmentsHorizontal, IconChartLine, IconPlugConnected, IconStethoscope } from '@tabler/icons-react';
import type { RouteObject } from 'react-router';

import type {
  BrokersTabAction,
  ClusterTabExtension,
  DashboardEdition,
  GroupAction,
  NavExtension,
  OverviewColumn,
  PlanView,
  SecurityPanel,
  TopicAction,
  TopicTab,
} from '../lib/edition';
import { ClusterDefaultsAction } from './brokers/ClusterDefaultsAction';
import { MoveLogDirsAction } from './brokers/MoveLogDirsAction';
import { ConfigurationPlanView } from './configuration/ConfigurationPlanView';
import { NewClusterPlanView } from './configuration/NewClusterPlanView';
import { CONFIGURATION, MESSAGE_TOOLS, MONITORING, PROBLEMS, SECURITY } from './features';
import { DeleteOffsetsAction } from './group/DeleteOffsetsAction';
import { ResetOffsetsAction } from './group/ResetOffsetsAction';
import { ProblemCountsCell } from './problems/ProblemCountsCell';
import { ListenersPanel } from './security/ListenersPanel';
import { ChangeListenersPlanView } from './security/ChangeListenersPlanView';
import { NewClusterListenersPlanView } from './security/NewClusterListenersPlanView';
import { CopyMessagesAction } from './topic/CopyMessagesAction';
import { DeleteRecordsAction } from './topic/DeleteRecordsAction';
import { ElectLeadersAction } from './topic/ElectLeadersAction';
import { SearchPanel } from './topic/SearchPanel';

export { useConfigCatalog } from './configuration/useConfigCatalog';
export { useNewClusterSettings } from './newClusterSettings';
export { useHostPathSettings } from './nodes/useHostPathSettings';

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
  {
    feature: CONFIGURATION,
    value: 'configuration',
    label: 'Configuration',
    icon: IconAdjustmentsHorizontal,
    load: () => import('./configuration/ConfigurationTab'),
  },
];

export const overviewColumns: OverviewColumn[] = [{ feature: PROBLEMS, header: 'Problems', Cell: ProblemCountsCell }];

export const topicActions: TopicAction[] = [
  { feature: MESSAGE_TOOLS, label: 'Copy messages', Component: CopyMessagesAction },
  { feature: MESSAGE_TOOLS, label: 'Delete records', Component: DeleteRecordsAction },
  { feature: CONFIGURATION, label: 'Elect preferred leaders', Component: ElectLeadersAction },
];

export const topicTabs: TopicTab[] = [{ feature: MESSAGE_TOOLS, value: 'search', label: 'Search', Component: SearchPanel }];

export const groupActions: GroupAction[] = [
  { feature: CONFIGURATION, label: 'Advanced reset', Component: ResetOffsetsAction },
  { feature: CONFIGURATION, label: 'Delete offsets', Component: DeleteOffsetsAction },
];

export const brokersTabActions: BrokersTabAction[] = [
  { feature: CONFIGURATION, label: 'Cluster defaults', Component: ClusterDefaultsAction },
  { feature: CONFIGURATION, label: 'Log directories', Component: MoveLogDirsAction },
];

export const securityPanels: SecurityPanel[] = [
  {
    feature: SECURITY,
    value: 'listeners',
    label: 'Listeners',
    icon: IconPlugConnected,
    applies: (cluster) => cluster.provider === 'docker' || cluster.provider === 'agent',
    Component: ListenersPanel,
  },
];

export const planViews: PlanView[] = [
  { type: 'apply-configuration', Component: ConfigurationPlanView },
  { type: 'bootstrap-cluster', Component: NewClusterPlanView },
  { type: 'bootstrap-cluster', Component: NewClusterListenersPlanView },
  { type: 'change-listeners', Component: ChangeListenersPlanView },
];
