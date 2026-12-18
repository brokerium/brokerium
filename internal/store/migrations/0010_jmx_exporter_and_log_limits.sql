-- SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

-- The Prometheus JMX exporter that Brokerium runs on the nodes of a cluster (ADR 0024, ADR 0027):
-- its version, its port and whether it listens on every address of the host (all) or on the
-- address the node advertises (node). Brokerium renders it into KAFKA_OPTS of every node it runs,
-- whatever the license, so that a cluster keeps its exporter; installing and removing it is the
-- Enterprise feature monitoring.
CREATE TABLE jmx_exporters (
    cluster_id TEXT PRIMARY KEY REFERENCES clusters (id) ON DELETE CASCADE,
    version    TEXT NOT NULL,
    port       INT NOT NULL CHECK (port BETWEEN 1 AND 65535),
    bind       TEXT NOT NULL DEFAULT 'all' CHECK (bind IN ('all', 'node')),
    updated_by TEXT NOT NULL DEFAULT '',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The limits of the Kafka application logs of the nodes of a cluster, part of its desired
-- configuration (ADR 0025): rolled files are kept log_max_age_days days and at most
-- log_max_files of each log. NULL keeps the defaults of 7 days and 100 files.
ALTER TABLE kafka_configurations
    ADD COLUMN log_max_age_days INT CHECK (log_max_age_days BETWEEN 1 AND 3650),
    ADD COLUMN log_max_files    INT CHECK (log_max_files BETWEEN 1 AND 10000),
    ADD CONSTRAINT kafka_configurations_log_limits CHECK ((log_max_age_days IS NULL) = (log_max_files IS NULL));
