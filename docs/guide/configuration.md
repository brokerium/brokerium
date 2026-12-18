# Kafka configuration (Enterprise)

The **Configuration** tab of a cluster keeps the Kafka configuration of its brokers in one place:
every broker key of the Kafka release of the cluster with its default, its documentation and how
it changes, the values that the configuration sets for the whole cluster and for single brokers,
and what the brokers report. Every change is a plan: dynamic keys change without a restart, static
keys and the heap with a rolling restart behind health gates
([ADR 0025](../adr/0025-kafka-configuration.md)).

The configuration is a feature of [Brokerium Enterprise](enterprise.md) (feature id
`configuration`, which also covers the
[consumer group tools and cluster defaults](groups-and-configs.md)). The configuration itself is
stored for both editions: Brokerium writes it into the `server.properties` of the nodes it runs
whatever the license, so a cluster keeps it when a license ends. The defaults that Brokerium gives
the clusters it creates are described in
[Clusters and providers](clusters.md#kafka-settings-of-clusters-that-brokerium-creates).

## The catalog of a release

The server contains a catalog of the broker and topic keys of every Kafka minor release from 3.5:
type, default, documentation, importance, whether the key is secret, whether it is read-only and
its update mode. The catalog is generated from the releases themselves (`make catalog`).

Brokerium takes the release of a cluster from its agents, else from the settings of Docker and
agent clusters, else estimates it from the protocol versions of the brokers. A release without a
catalog of its own, such as a release newer than the server, uses the catalog of the closest older
release, and the tab says so; so do clusters whose brokers run different releases (the oldest one
counts). Clusters before Kafka 3.5 and clusters whose release is unknown have no configuration:
the API answers 409 `kafka_version`.

With the feature, the configuration tables of a broker (**Dynamic configs** on the **Brokers**
tab), of a topic and of the **Cluster defaults** show the default of every key, its documentation
and whether it is read-only.

## The Configuration tab

**Sections** groups the keys most clusters set:

| Section | Keys |
| --- | --- |
| Storage and retention | `log.retention.*`, `log.segment.bytes`, `log.roll.*`, `log.cleanup.policy`, flushes, `message.max.bytes`, `compression.type` and more |
| Log cleaner | `log.cleaner.*` |
| Threads and socket buffers | `num.network.threads`, `num.io.threads`, `num.replica.fetchers`, recovery and background threads, socket buffers |
| Topic and group defaults | `auto.create.topics.enable`, `num.partitions`, `default.replication.factor`, `min.insync.replicas`, `group.initial.rebalance.delay.ms`, the settings of the offsets and transaction topics |
| Heap | `-Xms` and `-Xmx` of brokers and combined nodes, and of controllers |
| Kafka logs | the days and the number of rolled files that the nodes keep of every Kafka log, and what the agent of each node applies |
| Paths | read-only: the data directory each node reports, `log.dirs` and `metadata.log.dir` |
| Listeners | read-only: the listeners each broker reports |

**All keys** lists every broker key of the release, with a search in the names and the
documentation and a switch for the keys that the configuration sets. The button at the end of a row
sets values of single brokers.

An empty field keeps the default, shown greyed with where it comes from: the default of the Kafka
release, the reliability default of Brokerium or the value of the lab of Docker clusters. Each key
shows how it changes:

- **static, restarts the nodes:** Kafka reads the key from `server.properties` when it starts
  (read-only keys);
- **dynamic, no restart:** for the whole cluster and, if needed, for single brokers (cluster-wide
  keys);
- **dynamic, per broker:** only for single brokers (per-broker keys).

**Brokers report** shows the value every broker uses with its source: `server.properties`, dynamic
for the cluster, dynamic for the broker, or the default. **Read the brokers again** reads it anew.
**Save and review plan** opens the plan of `apply-configuration`; nothing changes until you confirm
it.

## Kafka logs

The nodes Brokerium runs keep the rolled files of `server.log`, `controller.log`,
`state-change.log`, `kafka-request.log`, `log-cleaner.log` and `kafka-authorizer.log` for 7 days
and at most 100 files of each log ([bounded log files](install.md#bounded-kafka-log-files)). The
section **Kafka logs** changes both limits for the cluster: **Days to keep rolled files** (1 to
3650) and **Rolled files to keep of each log** (1 to 10000). An empty field keeps its default, and
limits equal to the defaults are not stored. The table under the fields shows what the agent of
every node applies now, or that a node keeps the logging configuration of its Kafka release
(adopted nodes, agents before 0.5.0).

The limits are stored with the configuration (`logging` with `maxAgeDays` and `maxFiles`) and
written by the agents into the logging configuration they give Kafka. How a change applies depends
on the Kafka line of each node:

- **Kafka 4:** log4j2 reads its configuration only when Kafka starts, so the nodes restart one at a
  time behind health gates, like for a static key;
- **Kafka 3:** log4j never deletes rolled files; the agent deletes them every five minutes with the
  limits it was sent last, so writing the configuration of the node applies them without a
  restart.

Like the rest of the configuration, the limits stay on the clusters when the license ends, and a
cluster without the feature keeps 7 days and 100 files. Clusters whose nodes Brokerium does not run
cannot set them.

## What the configuration takes

- Broker keys of the catalog. Topic keys are refused: the configuration sets the broker keys that
  topics inherit, such as `log.retention.ms` for `retention.ms`.
- Not the keys that Brokerium derives from its own models: node ids (`node.id`, `broker.id`), roles
  (`process.roles`), the quorum (`controller.quorum.voters`, `controller.quorum.bootstrap.servers`,
  `zookeeper.connect`), listeners and their security (`listeners`, `advertised.listeners`,
  `listener.security.protocol.map`, `controller.listener.names`, `inter.broker.listener.name`,
  `security.inter.broker.protocol`, `listener.name.*`, `ssl.*`, `sasl.*`), data directories
  (`log.dirs`, `log.dir`, `metadata.log.dir`), the rack, the authorizer and cordoned log
  directories. Secrets are not kept either.
- Values of the type of the key, stored in the form Kafka reports them (`true`, `86400000`,
  `0.5`, lists without spaces), within the ranges Brokerium knows: counts of partitions, replicas
  and threads of at least 1, replication factors up to the number of brokers, a minimum of in-sync
  replicas up to its replication factor, ratios from 0 to 1.
- Static keys only for the whole cluster, per-broker keys only for single brokers.
- Heaps with `-Xms` and `-Xmx` once each, `-Xms` not above `-Xmx` and `-Xmx` of at least 256m.
- Limits of the Kafka logs of 1 to 3650 days and 1 to 10000 files, on clusters whose nodes all run
  on Brokerium.

The tab marks refused values in red. Kafka checks the dynamic changes too while the plan is made
(IncrementalAlterConfigs with `validateOnly`) and refuses values it does not take, such as an
unknown `compression.type`.

## New clusters

**Add cluster → Create on hosts with agents** and **Create in Docker**
([Clusters and providers](clusters.md#settings-and-cluster-id-of-new-clusters)) have a **Kafka
configuration** section: the sections of the tab (storage and retention, log cleaner, threads and
socket buffers, topic and group defaults), the heap and all keys of the Kafka release chosen in the
form, from 4.2.0. Every empty field shows the default that the new cluster gets, greyed with its
source: the default of the release, the reliability default of Brokerium for the brokers of the form
(a replication factor of 3 or the number of brokers, a minimum of 2 in-sync replicas or 1, the same
for the internal topics, `auto.create.topics.enable=false`) or, for Docker clusters, the value of the
lab. Paths and listeners follow from the hosts. The form checks the values like the tab and marks in
red what the server refuses when the plan is made; the plan lists the cluster id and every value.

`bootstrap-cluster` takes the configuration as `configuration`, with `cluster`, `brokers` (by the node
ids of the new brokers), `brokerHeap` and `controllerHeap` as in PUT of the configuration API, and
checks it in the same way against the catalog of the release. Static keys and the heap are allowed,
since Brokerium writes the `server.properties` of every node, and replication factors go up to the
number of brokers and combined nodes of the new cluster. The plan saves the configuration as
revision 1, audited as `cluster.configuration`, before it configures the first node, so the nodes
start with it; `details.configuration` of the plan lists it. Afterwards the tab shows and changes it
like the configuration of any other cluster. The limits of the Kafka logs are not part of
`configuration`: new clusters start with 7 days and 100 files, which [Kafka logs](#kafka-logs)
changes once the cluster runs.

### Cluster id

**Cluster id**, `kafkaClusterId` of `bootstrap-cluster`, replaces the generated id that
`kafka-storage format` writes on every node. Brokerium takes ids in the form in which Kafka writes
its own:

- 22 characters of unpadded base64url (`A`-`Z`, `a`-`z`, `0`-`9`, `-` and `_`) that encode 16 bytes,
  as `kafka-storage random-uuid` prints them, so the last character is `A`, `Q`, `g` or `w`;
- not one of the ids Kafka reserves: the zero id `AAAAAAAAAAAAAAAAAAAAAA` and
  `AAAAAAAAAAAAAAAAAAAAAQ`, the id of the metadata topic;
- not the id of a cluster Brokerium knows, registered or created by it, and not the id of the Kafka
  data that a host keeps.

The dice next to the field generates an id. Refused ids answer 400 `invalid_configuration` with a
problem of the key `kafkaClusterId`.

## Plans

`apply-configuration` compares the configuration with what the brokers report and changes only
what differs:

- **Dynamic keys** change with IncrementalAlterConfigs for the whole cluster (the default broker
  resource) or for single brokers, without a restart. Values for single brokers need the broker to
  serve.
- **Static keys** change in the `server.properties` of every node, followed by a rolling restart:
  controllers and combined nodes first with the quorum leader last, then the brokers, one at a time
  and each behind a health gate, then a preferred leader election.
- **The heap** restarts the nodes of the role whose heap changes.
- **The limits of the Kafka logs** restart the nodes on Kafka 4 and rewrite the configuration of
  the nodes on Kafka 3 ([Kafka logs](#kafka-logs)).
- A static value that the brokers already run only rewrites `server.properties`, without a restart.
- A value removed from the configuration returns to the default of Brokerium, else to the default
  of Kafka. On clusters without agents the dynamic value is removed and the brokers use their own
  `server.properties` again.

The steps are: a health gate, saving the configuration as a new revision, the dynamic changes for
the cluster and for single brokers, the restarts or rewrites, and reading the configuration of the
brokers again. The plan shows every change with the value the brokers have now and the one they
get, and warns about brokers that keep a value of their own, set outside the configuration, for a
key that the configuration sets for the whole cluster. A plan is made from one revision: when
someone saved another change in between, the API answers 409 `configuration_changed` and the step
that saves fails, so plan the change again.

Values set outside the configuration, with **Cluster defaults** or **Dynamic configs**, stay as
long as the configuration does not set their key. For a key that the configuration sets for the
whole cluster, `apply-configuration` sets the cluster-wide value back to the configured one; a
value of a single broker set with **Dynamic configs** stays, and the plan warns that the value of
the cluster does not apply to that broker.

## Clusters without agents

Brokerium writes `server.properties` only on the nodes it runs: agent and Docker clusters whose
nodes all run on Brokerium. Registered clusters, Amazon MSK, Confluent Cloud, Aiven, Strimzi and
clusters with adopted nodes change dynamic keys only. The tab disables static keys and the heap and
says why; the API refuses them. With Strimzi, set them in `spec.kafka` of the Kafka resource, which
may also revert dynamic values it does not have.

## API

| Request | What it does |
| --- | --- |
| `GET /api/v1/clusters/{id}/configuration` | The configuration with every key of the catalog, the values of the brokers, the paths and the listeners. `fresh=1` reads the brokers again. Role viewer. |
| `PUT /api/v1/clusters/{id}/configuration` | Replaces the configuration (`cluster`, `brokers` by node id, `brokerHeap`, `controllerHeap`, `logging`) with the `revision` it was loaded with and plans it. Role operator. |
| `PATCH /api/v1/clusters/{id}/configuration` | Like PUT for the stored configuration with these changes: a value sets a key, `null` removes it, `null` for a broker removes all its values, `null` for a heap or for `logging` returns to the default. |
| `GET /api/v1/clusters/{id}/configuration/catalog` | The broker and topic keys of the catalog of the release of the cluster. Role viewer. |
| `GET /api/v1/configuration/new-cluster?version=4.4.0&provider=docker&brokers=3` | The keys of the catalog of a release with the defaults that a new Docker or agent cluster with that many brokers and combined nodes gets, as the creation forms show them. Role viewer. |
| `POST /api/v1/clusters/{id}/operations` with `bootstrap-cluster` | Creates the nodes of a cluster; `configuration` and `kafkaClusterId` in its parameters set the configuration and the cluster id they start with ([new clusters](#new-clusters)). |

PUT and PATCH answer 201 with the planned operation, which `POST /api/v1/operations/{op}/confirm`
starts; with `dryRun` they answer 200 with the plan only. Refused values answer 400
`invalid_configuration` with a `problems` list (the key, the broker for values of single brokers and
the message), and so do plans of `bootstrap-cluster` with refused values or a refused cluster id;
values that Kafka refuses answer 400 `plan_failed`. The Community edition and licenses without the
feature refuse the configuration and the cluster id of `bootstrap-cluster` with 403
`license_required`.

## Audit

The audit log records the plan (`cluster.configuration.plan`), the confirmation
(`operation.confirm`), the saved configuration with the keys it set and removed and its revision
(`cluster.configuration`) and every IncrementalAlterConfigs (`broker.configs`, for the cluster or a
broker). The configuration of a new cluster is in the parameters of its plan (`operation.plan`) and
in `cluster.configuration` of the step that saves it, with the operation and revision 1.
