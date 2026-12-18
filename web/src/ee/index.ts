// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import type { RouteObject } from 'react-router';

import type {
  BrokersTabAction,
  ClusterTabExtension,
  DashboardEdition,
  GroupAction,
  NavExtension,
  OverviewColumn,
  TopicAction,
  TopicTab,
} from '../lib/edition';
import { ClusterDefaultsAction } from './brokers/ClusterDefaultsAction';
import { CONFIGURATION, MESSAGE_TOOLS } from './features';
import { DeleteOffsetsAction } from './group/DeleteOffsetsAction';
import { ResetOffsetsAction } from './group/ResetOffsetsAction';
import { CopyMessagesAction } from './topic/CopyMessagesAction';
import { DeleteRecordsAction } from './topic/DeleteRecordsAction';
import { ElectLeadersAction } from './topic/ElectLeadersAction';
import { SearchPanel } from './topic/SearchPanel';

export const ENTERPRISE_MARKER = 'brokerium-enterprise-dashboard-7c41e9';

export const dashboardEdition: DashboardEdition = { edition: 'enterprise', marker: ENTERPRISE_MARKER };

/** Pages of Enterprise features, inside the signed-in layout. */
export const enterpriseRoutes: RouteObject[] = [];

export const navExtensions: NavExtension[] = [];

export const clusterTabs: ClusterTabExtension[] = [];

export const overviewColumns: OverviewColumn[] = [];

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
];
