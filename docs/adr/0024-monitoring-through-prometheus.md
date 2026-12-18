# ADR 0024: Monitoring through Prometheus

- Status: accepted
- Date: 2026-11-20, refined 2026-12-18 with the JMX exporter of Brokerium
- Amends: [ADR 0010](0010-metrics.md)

## Context

The dashboard shows rates that the server estimates from offsets and log sizes over the last five
minutes, without history. Teams that run Kafka in production already collect broker metrics with
the Prometheus JMX exporter into their Prometheus and alert there. Brokerium should show those
metrics next to the cluster instead of storing a second copy.

## Decision

- **No metric storage in Brokerium.** The Monitoring tab (Enterprise feature `monitoring`)
  queries the team's Prometheus. Without one it shows the values the server samples now.
- **Data source.** One Prometheus per installation, set by an admin on the monitoring settings
  page or through `BROKERIUM_PROMETHEUS_URL` with basic or bearer authentication and a CA
  (`BROKERIUM_PROMETHEUS_USERNAME`, `BROKERIUM_PROMETHEUS_PASSWORD_FILE`,
  `BROKERIUM_PROMETHEUS_TOKEN_FILE`, `BROKERIUM_PROMETHEUS_CA_FILE`; Helm values
  `monitoring.prometheus.*`). The environment takes precedence; stored credentials are sealed like
  cluster credentials in the shared table `installation_settings`.
- **Cluster selector.** Each cluster has a PromQL label selector. By default it matches the
  exporter targets of its brokers, `instance=~"host1:9141|host2:9141"`, built from the broker
  addresses and the exporter port (9141 unless set for the cluster), plus the controllers whose
  endpoints the quorum reports, because in KRaft the active controller and offline partitions are
  metrics of the controllers. An admin can replace it, for example with `job="kafka-eu"`; it lives
  in the table `cluster_monitoring`, not in the cluster settings that operators edit. On a cluster
  with the exporter of Brokerium the default selector follows that exporter: the targets of the
  service discovery below, on its port.
- **Exporter of Brokerium.** `install-jmx-exporter` (feature `monitoring`) installs the JMX exporter
  on every node Brokerium runs, controllers included, through the agent commands of
  [ADR 0027](0027-agent-commands-for-0-5.md): `InstallArtifact` with the release and SHA-256 pinned
  in the server (1.7.0), `WriteFiles` with the profile of the node, and `KAFKA_OPTS` in a rolling
  restart behind health gates. The port is 9141 unless the plan sets another one, and the exporter
  listens on every address of the host or on the address the node advertises. The profiles are
  `kafka-kraft-3_0_0.yml` for KRaft nodes and `kafka-2_0_0.yml` for brokers on ZooKeeper, unchanged
  apart from a header; they keep the Apache License 2.0 of the exporter, and `make notices` names
  them in `NOTICE` ([ADR 0030](0030-third-party-notices.md)).
  The exporter of a cluster lives in the table `jmx_exporters` and, like the configuration of
  [ADR 0025](0025-kafka-configuration.md), is rendered whatever the license: every later restart
  keeps it and nodes that join get it. `remove-jmx-exporter` restarts the nodes without it and then
  deletes it. Clusters whose nodes Brokerium does not run, Strimzi and adopted nodes are not touched.
- **Service discovery.** `GET /metrics/targets` (Enterprise) lists the exporters that Brokerium runs
  in the format of the HTTP service discovery of Prometheus, one target group per node whose agent
  reports the exporter, with the labels `brokerium_cluster_id`, `brokerium_cluster`,
  `brokerium_node`, `brokerium_role` and `brokerium_kafka_node_id`. It takes the token of
  `GET /metrics` and answers like it without one, with a wrong one or without the license.
- **Profiles.** Panels use the metric names of the JMX exporter's example configurations
  `kafka-2_0_0.yml` and `kafka-kraft-3_0_0.yml` with `lowercaseOutputName: true`, for example
  `kafka_server_brokertopicmetrics_bytesin_total`,
  `kafka_server_replicamanager_underreplicatedpartitions` and
  `kafka_network_requestmetrics_totaltimems{quantile="0.99"}`. JVM metrics differ between exporter
  0.x (`jvm_memory_bytes_used`) and 1.x (`jvm_memory_used_bytes`), and 1.x adds `_total` to
  counters such as the idle time of the request handlers; the server detects which one a cluster
  exports and whether the KRaft metrics are present, and caches the answer for five minutes.
- **Queries.** The server runs range queries for a fixed set of panels: bytes in and out,
  messages in, produce and fetch request rates and their 99th percentile, partitions, leaders,
  under-replicated and offline partitions, ISR shrinks and expands, the active controller, request
  handler and network processor idle time, JVM heap, GC time, CPU and open files; per cluster,
  broker and topic. The browser never calls Prometheus, and the API takes panel ids, not PromQL.
- **Server metrics.** `GET /metrics` (Enterprise) exposes for every cluster its health and
  reachability, the problems by code and severity, consumer group lag per topic, the estimated
  rates, disk usage, and the under-replicated, offline and under-min-ISR partitions. It needs the
  bearer token `BROKERIUM_METRICS_TOKEN` or `BROKERIUM_METRICS_TOKEN_FILE` and answers 404
  without one. Other Enterprise features add their metrics through a registry, such as the
  problems by code and severity. The Helm chart can create a ServiceMonitor with that token.
  Prometheus then keeps the history of what only Brokerium computes, such as consumer group lag.

## Consequences

- Teams keep one metrics store and their alerts; Brokerium adds the cluster context.
- Clusters without an exporter show only current values until an exporter runs on their brokers;
  Brokerium installs one on the nodes it runs, and Prometheus finds it through the service
  discovery without a scrape configuration per cluster.
- Upgrading the exporter is a change of the pinned release in the server followed by
  `install-jmx-exporter` on the clusters; nodes keep the version they run until then.
- Exporter configurations that rename metrics need a custom selector or fall back to the current
  values; the profiles are data and can grow.
