// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

import { useMutation, useQueryClient } from '@tanstack/react-query';

import { api } from '../../api/client';
import { clusterKeys, clusterPath, refreshClusterView } from '../../api/clusters';
import { queryString } from '../../lib/format';

const groupPath = (clusterId: string, group: string, suffix: string) =>
  clusterPath(clusterId, `/groups/${encodeURIComponent(group)}${suffix}`);

/** Partitions of a topic; every partition when empty. */
export interface TopicSelection {
  topic: string;
  partitions?: number[];
}

export interface DeleteOffsetsRequest {
  topics: TopicSelection[];
}

export interface DeletedOffset {
  topic: string;
  partition: number;
  /** The committed offset before the deletion; -1 when there was none. */
  offset: number;
  error?: string;
}

export interface DeleteOffsetsResult {
  partitions: DeletedOffset[];
  deleted: number;
  failed: number;
  /** Topics whose offsets Kafka kept because the group is subscribed to them. */
  subscribed?: string[];
}

export type ResetStrategy = 'earliest' | 'latest' | 'timestamp' | 'offset' | 'shift' | 'duration';

/** Exactly one of topics and allTopics is set. */
export interface ResetRequest {
  topics?: TopicSelection[];
  allTopics?: boolean;
  to: ResetStrategy;
  /** Unix milliseconds, for to = 'timestamp'. */
  timestamp?: number;
  /** For to = 'offset', in exactly one partition. */
  offset?: number;
  /** Records forward when positive and back when negative, for to = 'shift'. */
  shift?: number;
  /** Go syntax such as 90m or 36h, for to = 'duration'. */
  duration?: string;
  dryRun: boolean;
}

export interface ResetChange {
  topic: string;
  partition: number;
  /** -1 when the group had no committed offset. */
  from: number;
  to: number;
  start: number;
  end: number;
  lagBefore: number;
  lagAfter: number;
  /** The start or the end of the log limited the new offset. */
  clamped?: boolean;
  error?: string;
}

export interface SkippedPartition {
  topic: string;
  partition: number;
  reason: string;
}

export interface ResetResult {
  offsets: ResetChange[];
  skipped?: SkippedPartition[];
  lagBefore: number;
  lagAfter: number;
  failed: number;
  dryRun: boolean;
}

export function useDeleteOffsets(clusterId: string, group: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (req: DeleteOffsetsRequest) =>
      api.del<DeleteOffsetsResult>(groupPath(clusterId, group, `/offsets${queryString({ confirm: group })}`), req),
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: clusterKeys.group(clusterId, group) });
      void refreshClusterView(qc, clusterId);
    },
    // The dialog shows the error, such as the topics that the group is subscribed to.
    meta: { silent: true },
  });
}

export function useResetGroupOffsets(clusterId: string, group: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (req: ResetRequest) => api.post<ResetResult>(groupPath(clusterId, group, '/offsets/reset'), req),
    onSuccess: (res) => {
      if (!res.dryRun) void qc.invalidateQueries({ queryKey: clusterKeys.group(clusterId, group) });
    },
    meta: { errorTitle: 'Offset reset failed' },
  });
}
