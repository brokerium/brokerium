# ADR 0025: Kafka configuration of clusters

- Status: accepted
- Date: 2026-11-20

## Context

Brokerium renders `server.properties` of the nodes it runs from a fixed map in
`internal/nodes/render.go`, with values tuned for the lab: 16 MiB segments, 6 partitions per new
topic, no initial rebalance delay, a 512 MB heap. Cluster settings are a free JSON map that the
API stores as given. Operators can change the dynamic configuration of one broker and of topics,
but they cannot see the defaults of their Kafka version, change static settings, or set storage,
retention, threads, buffers or topic defaults when they create a cluster.

## Decision

- **Catalog.** For every supported Kafka minor release from 3.5, the server embeds a catalog of
  broker and topic keys: type, default, documentation, importance, sensitivity, whether the key
  is read-only and its update mode (`read-only`, `per-broker`, `cluster-wide`). `make catalog`
  generates it in the lab: it starts each release, reads DescribeConfigs with documentation and
  synonyms from a broker and a new topic, and takes the update modes and the importance from the
  configuration pages of the Kafka documentation of that release. The catalog is data in
  `internal/kafkaconfig`; adding a release means generating one more file. Defaults are the
  DEFAULT_CONFIG synonyms; a topic key defaults to the synonym of the broker key it inherits
  from or, where Kafka reports none (`retention.ms`, `segment.ms`), to the value of the new topic
  on a node that sets nothing topics inherit. Where the documentation and the read-only flag of
  Kafka disagree, Kafka decides; a line without configuration pages uses those of the closest
  line, and its file says so. The throttles of reassignments, which Kafka reports only once they
  are set, are not in the catalog.
- **Typed configuration.** A cluster has a desired configuration: values for broker keys for the
  whole cluster and, for dynamic keys, for single brokers; static keys apply to every node, and
  per-broker keys only to single brokers. It is stored in `kafka_configurations` with a revision
  that counts the saved changes. Brokerium owns the keys it derives from other models (`node.id`
  and `broker.id`, `process.roles`, the quorum and `zookeeper.connect`, listeners with their TLS
  and SASL keys, `log.dirs`, `log.dir` and `metadata.log.dir`, the rack, the authorizer and
  `cordoned.log.dirs`) and refuses them in the configuration, like secrets and topic keys. Unknown
  keys are refused unless the catalog of the cluster's version lists them. Values must match the
  type of their key and the ranges Brokerium knows (positive counts, replication factors up to the
  number of brokers, a minimum of in-sync replicas up to its replication factor, ratios from 0 to
  1); they are stored in the form Kafka reports them.
- **Defaults.** An empty field means the default of the cluster's Kafka version and is shown
  greyed with its source. Clusters that Brokerium creates keep these reliability values unless
  the operator changes them: `default.replication.factor` and the replication factor of internal
  topics 3 (or the number of brokers when smaller), `min.insync.replicas` and
  `transaction.state.log.min.isr` 2 (or 1 with one broker), `auto.create.topics.enable=false`.
  The replication factor and the minimum of in-sync replicas follow from the brokers at creation
  and stay in the settings of the cluster. Docker clusters keep the lab values. Agent clusters
  created before 0.5.0 keep the values they run with: migration 0009 writes `num.partitions=6`,
  `group.initial.rebalance.delay.ms=0` and `log.segment.bytes=16777216` into the configuration of
  every agent cluster with nodes and keeps the heaps of the lab in its settings, so nothing changes
  on the next restart.
- **Changes are plans.** `apply-configuration` compares the desired configuration with what the
  live brokers report and changes only what differs. Dynamic keys change through
  IncrementalAlterConfigs, cluster-wide or per broker, without a restart; Kafka validates them
  (`validateOnly`) while the change is planned. Static keys change the rendered `server.properties`
  of every managed node, followed by a rolling restart with health gates; a static value the
  brokers already run only rewrites the files. A value removed from the configuration returns to
  the default of Brokerium, else of Kafka. The plan saves the configuration as the next revision
  first and fails when it was made from an older one. Clusters without agents only change dynamic
  keys, and a removed value goes back to their own `server.properties`; the dashboard disables the
  static keys and says why. Dynamic values set outside the configuration, such as cluster-wide
  defaults, stay until the configuration sets their key.
- **Heap.** Broker and controller heaps are part of the configuration (`-Xms` and `-Xmx`, by
  default the 1 GB of `kafka-server-start.sh` for clusters created from 0.5.0). They stay in the
  settings of the cluster, which Community reads as before; a change restarts the nodes of its
  role.
- **Dashboard.** A Configuration tab with sections: storage and retention, log cleaner, threads
  and socket buffers, topic and group defaults (`auto.create.topics.enable`, `num.partitions`,
  `group.initial.rebalance.delay.ms`), heap, paths, listeners, and a view of all keys of the
  release with a search. Paths and listeners are read-only until they can change. Configuration
  tables of brokers and topics show the default, the documentation and whether a key is read-only.
- **New clusters.** The forms that create agent and Docker clusters get the same sections, the
  heap and the view of all keys for the chosen version (from 4.2.0), with the defaults the new
  cluster gets: the reliability values for the brokers of the form and, for Docker clusters, the
  lab values; paths and listeners follow from the hosts. `bootstrap-cluster` takes the
  configuration and checks it with the validator of the configuration API against the catalog of
  that version, with the node ids of the new brokers and static keys and the heap allowed. The
  plan saves it as revision 1 after the cluster settings and before the first node is
  configured, so the nodes start with it, and audits it as a saved configuration. Clusters
  created without one start with the defaults above.
- **Cluster id.** A new cluster can get a cluster id of the operator's choice instead of a
  generated one, in the form Kafka writes ids: 16 bytes as the 22 characters of unpadded
  base64url of `Uuid.toString`, which `kafka-storage format` read with `Uuid.fromString` up to
  Kafka 3.8 (from 3.9 it stores any string), and none of `Uuid.RESERVED` (the zero id and the id
  of the metadata topic). Ids that a cluster Brokerium knows already has, or whose data a host
  keeps, are refused, so that new controllers never start over the metadata of another cluster.
- **Edition.** The catalog, the configuration API, the tab, the sections of the creation forms
  and the configuration and cluster id of `bootstrap-cluster` are the Enterprise feature
  `configuration`; Community code offers the parameters of `bootstrap-cluster` through an
  extension point and refuses them without it. The configuration itself is data of both
  editions: Community renders a stored configuration too, so a cluster keeps it when a license
  ends. Correcting the built-in defaults for agent clusters (Kafka defaults except the
  reliability values above) is a fix in both editions.

## Consequences

- Operators set the configuration of a cluster in one place and see what Kafka would use
  without them.
- Every change has a plan; static changes cost a rolling restart, dynamic ones do not.
- The catalog has to be generated for every new Kafka minor release; a cluster on a release
  without a catalog uses the catalog of the closest older release and says so.
- Kafka from 4.1 records `min.insync.replicas` as a cluster-wide dynamic value, equal to its
  default, when it creates a cluster: a dynamic value is not always one an operator set.
- Applying the configuration sets the cluster-wide values of its keys back to the configured
  ones, also when someone changed them with the cluster-wide defaults in the meantime. Values of
  single brokers set outside the configuration stay; the plan warns about them.
