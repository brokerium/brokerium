-- SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

-- The desired Kafka configuration of a cluster (ADR 0025): values of broker keys for the whole
-- cluster and, by node id, for single brokers. Brokerium renders them into the server.properties
-- of the nodes it runs; the heap stays in the settings of the cluster. revision counts the saved
-- changes, so that a plan made from one revision cannot overwrite a later one.
CREATE TABLE kafka_configurations (
    cluster_id     TEXT PRIMARY KEY REFERENCES clusters (id) ON DELETE CASCADE,
    cluster_values JSONB NOT NULL DEFAULT '{}',
    broker_values  JSONB NOT NULL DEFAULT '{}',
    revision       BIGINT NOT NULL DEFAULT 1,
    updated_by     TEXT NOT NULL DEFAULT '',
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Agent clusters created before 0.5.0 were rendered with the values of the lab; they keep them, so
-- that their next restart changes nothing. Clusters whose nodes all keep their own
-- server.properties (adopted nodes) were never rendered.
INSERT INTO kafka_configurations (cluster_id, cluster_values, updated_by)
SELECT c.id, '{"num.partitions": "6", "group.initial.rebalance.delay.ms": "0", "log.segment.bytes": "16777216"}', 'brokerium'
FROM clusters c
WHERE c.provider = 'agent' AND EXISTS (
    SELECT 1 FROM nodes n
    WHERE n.cluster_id = c.id AND n.role <> '' AND NOT COALESCE((n.status ->> 'adopted')::boolean, false));

-- Their heap was the one of the lab where the settings name none; new agent clusters get 1 GB.
UPDATE clusters SET settings = settings || '{"brokerHeap": "-Xmx512m -Xms512m"}'
WHERE id IN (SELECT cluster_id FROM kafka_configurations) AND NOT settings ? 'brokerHeap';
UPDATE clusters SET settings = settings || '{"controllerHeap": "-Xmx384m -Xms384m"}'
WHERE id IN (SELECT cluster_id FROM kafka_configurations) AND NOT settings ? 'controllerHeap';
