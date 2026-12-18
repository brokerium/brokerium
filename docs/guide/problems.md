# Problems (Enterprise)

Health shows what is broken now. **Problems** also show the settings and the placement that break
later or hide a risk: topics whose replication factor cannot satisfy `min.insync.replicas`,
internal topics with too few replicas, brokers without data, brokers whose settings or releases
differ, listeners that let unauthenticated clients in, agents that stopped reporting, and hosts
whose kernel, Java or Kafka installation do not suit Kafka. Each problem
explains the risk, names the values behind it and, where Brokerium can fix it, offers an operation
with its parameters filled in ([ADR 0023](../adr/0023-problems.md)).

Problems are a feature of [Brokerium Enterprise](enterprise.md) (feature id `problems`). The
cluster page has a **Problems** tab, and the overview has a **Problems** column with the number of
critical, warning and info problems of every cluster.

## How problems are found

Brokerium evaluates the rules after every snapshot of a cluster: every 15 seconds by default
(`BROKERIUM_SNAPSHOT_INTERVAL`), when someone opens or refreshes the cluster and while operations
run. The rules read the snapshot with the release and the mode of every broker, the health of the
cluster, the configurations of the brokers and the agent nodes assigned to the cluster with their
host facts; apart from `agent-not-seen` and the `host-*` rules they work without agents, on KRaft
and on ZooKeeper-based clusters.

The problems themselves are not stored. The database keeps a state for each problem: when it was
first and last seen, who acknowledged it and until when it is muted. A problem is identified by its
code and its object (the cluster, a broker, a topic or an agent node), so its state holds while the
problem comes and goes, for example while a broker restarts. States of problems that were not seen
for 30 days are deleted, and so are the states of deleted clusters.

Severities:

- **critical:** writes fail or data is at risk now;
- **warning:** the next broker failure, restart or growth turns the setting into an outage or data
  loss;
- **info:** works, but a better setting is known.

## Rules

| Code | Severity | Finds | Fixes |
| --- | --- | --- | --- |
| `topic-rf-below-min-isr` | critical | A topic whose replication factor is below its effective `min.insync.replicas` (the value of the topic or the broker default): every write with `acks=all` fails with `NOT_ENOUGH_REPLICAS`. | Raise the replication factor; or set `min.insync.replicas` to one below the replication factor, at least 1. |
| `internal-topic-rf-low` | warning | `__consumer_offsets`, `__transaction_state` or `__share_group_state` with fewer than 3 replicas on a cluster with 3 or more brokers. | Raise the replication factor to 3. Also set the broker setting that creates the topic (`offsets.topic.replication.factor`, `transaction.state.log.replication.factor`, `share.coordinator.state.topic.replication.factor`) in `server.properties`. |
| `topic-rf-one` | warning | A topic with one replica per partition on a cluster with more than one serving broker. | Raise the replication factor. |
| `topic-rf-equals-min-isr` | warning | A replication factor equal to `min.insync.replicas` and above 1: while one broker of a partition is down, writes with `acks=all` to it fail. | Raise the replication factor; or lower `min.insync.replicas` by one. |
| `topic-min-isr-one` | info | `min.insync.replicas` 1 with 2 or more replicas: `acks=all` acknowledges writes that only the leader has. | Set `min.insync.replicas` to 2 (replication factor 3 or more), or raise the replication factor to 3 first. |
| `consumer-offsets-partitions` | info | `__consumer_offsets` with fewer partitions than brokers: some brokers coordinate no consumer groups. Kafka cannot change the number of partitions of this topic. | None. |
| `broker-without-replicas` | warning | A serving, uncordoned broker without replicas while the cluster has at least as many replicas as such brokers, usually a broker added without a rebalance. | Rebalance. |
| `replica-skew` | info | Brokers with more than 1.3 times the mean number of replicas and at least 10 replicas above the mean. | Rebalance. |
| `data-skew` | warning | Brokers with more than 1.5 times the mean data and more than 1 GiB of data. | Rebalance. |
| `agent-not-seen` | warning | A node of the cluster whose agent was not seen for more than a day, or never connected in its first day. | None: check the `brokerium-agent` service on the host. |
| `broker-configs-differ` | warning | Configs with different values on the brokers (see the notes for the configs that do not count). | Align the dynamic configs to one cluster-wide value; change the read-only ones in `server.properties` and restart the brokers one at a time. |
| `broker-versions-differ` | warning | Brokers on different Kafka releases, outside a rolling upgrade a combination that is rarely tested. | None: finish the rolling upgrade. |
| `metadata-version-behind` | info | A KRaft cluster whose `metadata.version` is below the level its brokers support, so the features of the newer releases stay off. Brokers on different releases wait for `broker-versions-differ`. | Finalize the upgrade (irreversible for most levels). |
| `inter-broker-protocol-behind` | info | Brokers of a ZooKeeper-based cluster whose `inter.broker.protocol.version` is older than the release they run. | None: set it in `server.properties` and restart the brokers one at a time. |
| `listener-plaintext-open` | warning | PLAINTEXT listeners other than the controller listeners on brokers that let unauthenticated clients in: without an authorizer, with `allow.everyone.if.no.acl.found=true` where the broker shows it, or with an authorizer that admits Brokerium while it connects without authentication. | None: require authentication or keep the listeners private, and use ACLs. |
| `listener-sasl-plain-cleartext` | warning | SASL_PLAINTEXT listeners that accept the mechanism PLAIN (`sasl.enabled.mechanisms` of the listener or the broker): passwords cross the network in clear text. | None: use SASL_SSL for PLAIN, or SCRAM. |
| `internal-topic-settings` | warning | `offsets.topic.replication.factor` or `transaction.state.log.replication.factor` below 3, or `transaction.state.log.min.isr` below 2, on a cluster with 3 or more brokers. | None: change `server.properties` and restart the brokers one at a time. |
| `health-<code>` | of the issue | Every current health issue of the cluster, for example `health-under_min_isr` or `health-broker_fenced`, so that the tab lists everything in one place. `mixed_versions` shows as `broker-versions-differ`. | None. |
| `host-kafka-jars-mixed` | warning | The `libs` directory of the Kafka installation that a node runs has Kafka jars of several releases, for example `kafka-clients-3.9.0.jar` and `kafka-clients-3.9.1.jar` after a release was copied over another one. | None: delete the jars of the other releases, or install the release again into an empty directory. |
| `host-socket-buffers-capped` | warning | `socket.send.buffer.bytes` above `net.core.wmem_max`, or `socket.receive.buffer.bytes` or `replica.socket.receive.buffer.bytes` above `net.core.rmem_max`, on the host of a broker: Linux caps the buffers silently. | None: raise the kernel limits with `sysctl`, or lower the buffers of Kafka. |
| `host-log-dir-growing` | warning | The Kafka log directory (`LOG_DIR`) of a node gains more than 1 GiB a day, measured over at least 50 minutes of the consecutive host facts of the last hour. | None: find the logger that writes so much, and keep fewer rolled files with the [log limits](configuration.md#kafka-logs). |
| `host-java-old` | warning | A node runs Kafka on a Java release older than the oldest one Brokerium accepts for its Kafka line (`internal/kafkacompat`): Java 11 for 3.x, whose Java 8 is deprecated since Kafka 3.0, and Java 17 for 4.x. | None: install a supported Java and restart the node. |
| `host-kernel-old` | info | A host runs a Linux kernel older than 4.18, the kernel of Red Hat Enterprise Linux 8 and the oldest line of the distributions that still have standard support. | None: move the host to a supported release. |
| `host-autostart-off` | warning | Kafka runs on a node whose unit `brokerium-kafka.service` is not `enabled`, so systemd does not start it when the host boots. | None: run the install command of the Nodes page on the host again, or `systemctl enable` the unit. |
| `host-max-map-count-low` | warning, critical | The memory maps that the log segments of a broker need, estimated below, exceed 80 % of `vm.max_map_count` of its host (warning) or all of it (critical). | None: raise `vm.max_map_count`, for example to 262144. |
| `host-swap` | warning | A host with swap and `vm.swappiness` above 1: the kernel may move the heap of Kafka to swap. | None: set `vm.swappiness` to 1 or turn swap off. |
| `host-thp-always` | info | Transparent huge pages are `always` on the host: compaction of memory for huge pages stalls the JVM now and then. | None: set them to `madvise` or `never`. |

Notes on the rules:

- A topic gets at most one of the replication findings: the first of the table that applies.
- The `min.insync.replicas` rules apply only when Brokerium could read the configs of the topic.
- Raising the replication factor targets 3, or `min.insync.replicas` + 1 when that is higher, but
  never more than the brokers that serve and are not cordoned.
- The placement rules (`broker-without-replicas`, `replica-skew`, `data-skew`) compare the brokers
  that serve and are not cordoned. They wait while partitions are reassigned and skip clusters whose
  service manages placement (Confluent Cloud, Aiven).
- The broker rules read the configurations of the brokers, which Brokerium reads every five minutes
  and when brokers join, so a changed setting shows there within five minutes. They work on KRaft
  and on ZooKeeper-based clusters; `metadata-version-behind` applies to KRaft, and
  `inter-broker-protocol-behind` to ZooKeeper and migration mode.
- `broker-configs-differ` leaves out the configs that differ by design (ids, listeners and
  `listener.*`, log and metadata directories, racks, TLS keystores and truststores,
  `process.roles`), cordons and replication throttles, sensitive configs, configs that some brokers
  do not know, and configs at their default on every broker, whose defaults change between
  releases.
- `broker-versions-differ` compares the releases that the agents report or, without agents, that
  Brokerium estimates from the protocol versions of the brokers; estimates such as `3.4 to 3.5`
  that overlap count as one release.
- The `host-*` rules read the host facts that agents from 0.5.0 report about every five minutes
  (see [the facts](install.md#agents-on-virtual-machines-and-bare-metal)), and only facts of the
  last hour. Nodes of older agents,
  of other clusters, adopted nodes for `host-autostart-off`, and facts the agent could not read
  (unknown kernel settings, no Kafka process, no log directory) give no finding.
- `host-log-dir-growing` adds up what the log directory gained between consecutive host facts, so
  the rollovers that delete files do not hide the growth. The server keeps the facts of the last
  hour in memory: after a restart of the server the rule needs 50 minutes of facts again.
- `host-max-map-count-low` estimates two memory maps per log segment, its offset index and its time
  index, and the segments of a replica as its size divided by `segment.bytes` of its topic (1 GiB
  by default), at least one per replica. Segments that roll by time (`segment.ms`) make more of
  them, so the estimate is a lower bound; the JVM needs some thousand maps of its own on top.
- `host-java-old` compares the Java release that runs Kafka with the oldest one that Brokerium
  accepts for its line; newer Java releases that the documentation of the line does not list pass.
- Kafka shows `allow.everyone.if.no.acl.found` and `super.users` as sensitive, without their
  values. When Brokerium connects to a cluster over PLAINTEXT without credentials, it is
  `User:ANONYMOUS` like every client of a PLAINTEXT listener, and reading the broker configurations
  needs `DESCRIBE_CONFIGS` on the cluster: if the authorizer admits it, `listener-plaintext-open`
  counts the brokers, because unauthenticated clients have at least that access. When Brokerium
  connects with credentials, the rule finds the brokers without an authorizer and those that show
  the value.

## Fixes

A problem can offer fixes: operations with parameters that the server computed. The button of a
problem carries the label of the recommended fix, for example **Raise the replication factor to
3**; **Other fixes** lists the alternatives. A fix opens its parameters, which you can change, for
example the replication factor or the throttle, and then the plan preview of the operation. Nothing
changes until you confirm the plan, and the operation runs like every other one: step by step, behind
health gates, recorded in the audit log ([Operations](operations.md)).

The fixes use these operations:

- `change-replication-factor` (Enterprise): raises or lowers the replication factor of topics,
  internal topics included;
- `alter-topic-configs` (Enterprise): sets or removes topic configs such as `min.insync.replicas`;
- `align-broker-configs` (Enterprise): gives dynamic broker configs one cluster-wide value and
  removes the values of single brokers; it refuses read-only and sensitive configs, those that
  differ by design and the cordons and throttles of operations;
- `rebalance`;
- `finalize-upgrade`.

## Acknowledging and muting

- **Acknowledge** marks a problem as known: it stays in the list with the name of the user who
  acknowledged it. **Unacknowledge** removes the mark.
- **Mute** hides a problem for an hour, a day, 7 days or 30 days (the API takes any time in the
  future). **Show muted** lists muted problems, and the overview counts them apart from the others.
  **Unmute** shows the problem again.

Viewers see problems; operators and admins acknowledge, mute and plan fixes. The audit log records
`problem.acknowledge`, `problem.unacknowledge`, `problem.mute` and `problem.unmute`.

## Metrics

With the [metrics endpoint](monitoring.md#the-metrics-endpoint) `GET /metrics` on and a license
that covers `monitoring` and `problems`, the server exposes
`brokerium_cluster_problems{cluster,code,severity}`: the number of current problems of a cluster
with a code and a severity, without the muted ones, from the latest evaluation and without
requests to Kafka. A code without problems has no series, so an alert such as
`sum by (cluster) (brokerium_cluster_problems{severity="critical"}) > 0` fires while a cluster has
a critical problem that nobody muted.

## API

| Request | Role | What it does |
| --- | --- | --- |
| `GET /api/v1/clusters/{id}/problems` | viewer | The current problems of a cluster with their states; muted problems only with `?muted=true`. |
| `GET /api/v1/problems` | viewer | The number of problems of every cluster by severity, muted problems counted apart. |
| `POST /api/v1/clusters/{id}/problems/{fingerprint}/acknowledge` | operator | Acknowledges a current problem; `DELETE` removes the acknowledgement. |
| `POST /api/v1/clusters/{id}/problems/{fingerprint}/mute` | operator | Mutes a current problem until `until` (RFC 3339); `DELETE` unmutes it. |

Without a license that covers `problems`, these routes and the Enterprise fix operations answer 403
`license_required`. See the [REST API](../../api/openapi.yaml) for the schemas.
