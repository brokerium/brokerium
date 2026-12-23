# Operations

Every change to cluster topology is an **operation**. Planning is a dry run: the server
computes the steps and, for data moves, the before and after distribution. Nothing changes
until you confirm; irreversible operations ask for the cluster name. Steps run one at a time
and are stored in PostgreSQL, so an operation continues after a server restart. You can pause,
resume or cancel; cleanup steps (for example removing replication throttles) run in every
case. Only one operation runs per cluster. Each step, with its progress, result or error, is
stored with its operation and shown on the operation page. The audit log records who planned,
confirmed, paused, resumed, cancelled or discarded an operation (`operation.plan`,
`operation.confirm`, `operation.pause`, `operation.resume`, `operation.cancel`,
`operation.discard`) and, when it ends, its result as `operation.<type>`, for example
`operation.rolling-restart`, next to the other changes made through the API, such as
`cluster.update` or `node.update`.

## Safety rules

- A health gate runs before the first step and after every batch or node: no offline
  partitions, nothing under `min.insync.replicas`, no under-replicated partitions except
  those being moved, a quorum leader (the controller broker on ZooKeeper-based clusters), no
  lagging voters and no fenced or offline broker except the one the operation replaces. Changing
  the replication factor of topics does not count the under-replicated and
  under-`min.insync.replicas` partitions of these topics, which are often the reason for the
  change.
- Before a batch of replica moves, no broker that receives replicas in the batch may have a
  volume 90% full or more. Brokers that only give replicas away may be full, so a full broker
  can be drained or rebalanced onto new brokers; restarts, upgrades and quorum changes add no
  data and ignore disks.
- Reassignments carry full target replica lists, run in batches, and are throttled on the
  brokers and topics involved; throttles are always removed afterwards.
- Cordoned and offline brokers never receive replicas; racks are respected.
- One quorum change at a time: a new controller catches up as an observer before it becomes a
  voter; the last voter is never removed.
- Storage is formatted with the Kafka release that will run the node.
- Kafka starts only on hosts where no other Kafka process runs, such as the operator's own unit
  of an adopted node; plans warn about such hosts and their steps fail with the process id and
  its user. After a restart or an upgrade the agent must report a new Kafka process that runs
  the expected release (agents from 0.3.2 on, which read the process from `/proc`).

## Types

| Operation | What it does |
| --- | --- |
| Rebalance | Plans moves with the built-in balancer (hard goals: replication factor, racks, capacity, excluded brokers; soft goals: replicas, leaders, data, traffic and per-topic spread), then executes them throttled in batches and elects preferred leaders. Modes: even, replicas only, leaders only. |
| Move partitions | Your own target replica lists, with the same preview and execution. |
| Elect preferred leaders | Moves leadership back to the first replica, in every topic or, with Brokerium Enterprise, in one topic from the topic page. |
| Cordon broker | Excludes a broker from new replicas (KIP-1066, Kafka 4.3+ on every broker). |
| Drain / decommission broker | Cordons, moves every replica away, then (decommission) stops the node, releases its agent host and unregisters the broker. Kafka 4.3+ on every broker. Refused for [combined nodes](clusters.md#combined-nodes). |
| Unregister broker | Removes a dead broker's registration. |
| Add brokers | Starts brokers on agent hosts you choose or in new Docker containers, waits for them, rebalances onto them. |
| Replace broker | For a lost broker: the same id on an empty disk, on its host or another one (followers re-replicate), or a new id on another host with its replicas moved over and the old id unregistered. Refused for combined nodes. |
| Add / remove controller | Grows or shrinks a dynamic quorum one voter at a time; a new controller runs on an agent host you choose. Combined nodes are not removed. |
| Migrate quorum | Moves a static quorum to a dynamic one (`kraft.version` 1, Kafka 4.1+ on every node). Irreversible. |
| Rolling restart | Restarts nodes one at a time: controllers and combined nodes first with the quorum leader last, then brokers. Each node must come back as a new Kafka process; a combined node also waits for its replicas to be in sync. |
| Rolling upgrade | Downloads the release on every node, then restarts them one at a time on it and checks that each runs the new release. Checks the upgrade path, the Java runtimes and `metadata.version` first and warns about known defects ([upgrades](#upgrades)). |
| Finalize upgrade | Raises `metadata.version` and other features. Irreversible. |
| Scale node pool | Strimzi broker pools, see [clusters](clusters.md#strimzi). |
| Create / delete cluster nodes | Creates the controllers, brokers and combined nodes of a cluster on agent hosts you choose ([agent clusters](clusters.md#agent-clusters)) or in Docker, on Kafka 4.2.0 or later; deletes Docker lab clusters. |
| Change replication factor (Enterprise) | Raises or lowers the replication factor of topics, internal topics included. New replicas go to the least loaded brokers by replicas and data, on racks the partition uses least; lowering removes replicas from the end of the list, those on stopped brokers and out of sync first, and keeps the leader and the preferred replica. Runs as throttled, batched reassignments and ends with a preferred leader election. Refuses a replication factor above the serving brokers and warns about one below `min.insync.replicas`. |
| Change topic configs (Enterprise) | Sets or removes configs of topics, such as `min.insync.replicas`. The brokers validate the change when it is planned; the plan shows the old and the new values and warns when producers with `acks=all` would fail. |
| Align broker configs (Enterprise) | Gives dynamic broker configs one cluster-wide value, the value most brokers have or one you choose, and removes the values of single brokers. Refuses read-only and sensitive configs, those that differ by design (ids, roles, listeners, log and metadata directories, racks, TLS stores) and the cordons and replication throttles of operations. |
| Apply configuration (Enterprise) | Applies the Kafka configuration of the cluster ([Kafka configuration](configuration.md)): dynamic keys through IncrementalAlterConfigs for the whole cluster or single brokers, validated by the brokers when it is planned; static keys and the heap in the `server.properties` of the nodes Brokerium runs, followed by a rolling restart; the limits of the Kafka logs with a rolling restart of the nodes on Kafka 4. Clusters without agents change dynamic keys only. |
| Install the JMX exporter (Enterprise) | Installs the Prometheus JMX exporter with its checksum and the profile of every node on the nodes Brokerium runs, then restarts them one at a time with the exporter in `KAFKA_OPTS` ([Monitoring](monitoring.md#the-jmx-exporter-of-brokerium)). Refuses clusters without agents and agents before 0.5.0. |
| Change listeners (Enterprise) | Moves a cluster whose nodes Brokerium runs to other listeners, ports, TLS, SASL, bind addresses and PLAIN users in up to four phases, each a rolling restart of the nodes whose `server.properties` change: add the new listeners next to the old ones, switch the inter-broker and controller listeners, move the connection of Brokerium, remove the old listeners. Clients outside Brokerium move to the new listeners between the first and the last phase; a cancelled change leaves listeners that every node reaches the others on ([changing the listeners of a running cluster](security.md#changing-the-listeners-of-a-running-cluster)). A new controller listener needs a dynamic quorum on Kafka 4.1 or later. |
| Remove the JMX exporter (Enterprise) | Restarts the nodes one at a time without the exporter Brokerium installed, then deletes the jar and the profile from them. |
| Move log directories (Enterprise) | Adds data directories to `log.dirs` of a broker that Brokerium runs, moves the replicas of the broker between its log directories and retires or empties directories, with restarts behind health gates ([log directories](#log-directories)). Needs KRaft, Kafka 3.8.0 or later and `metadata.version` 3.7-IV2 or later. |

Which operations a cluster offers depends on its Kafka mode and the versions of its brokers
([Kafka versions and modes](clusters.md#kafka-versions-and-modes)): ZooKeeper-based clusters
offer rebalancing, partition moves and leader elections, and in Enterprise the changes of
replication factors, topic configs and broker configs.

## Upgrades

`rolling-upgrade`, on the **Upgrade** tab of a cluster, installs a Kafka release on every node of
an agent or Docker cluster and restarts the nodes one at a time; Strimzi clusters get the release
through their `Kafka` resource. `finalize-upgrade` raises `metadata.version` afterwards.

**The release a cluster runs** comes from the agents: each reports the release of the Kafka
process on its node. Brokers whose agent reports nothing, and the brokers of clusters without
agents, count with the release their protocol versions tell, such as `4.3`; Strimzi clusters take
the release of their `Kafka` resource. Upgrades do not reach brokers without an agent of the
cluster, and the plan names them. The release in the cluster settings is the one that nodes added
later get: a plan for a release that every node runs already only records it there.

**The releases on offer** are the releases of the release list that are newer than what the nodes
run. The tab offers those that the checks allow, proposes the newest of them, and for newer
releases that it does not offer says what is wrong and what to do. The plan runs the same checks:

| Check | Rule |
| --- | --- |
| Path | Any later release of the same line or of a later line, in one rolling upgrade. KRaft clusters reach Kafka 4.x from 3.3 on. ZooKeeper-based clusters reach 4.x only through 3.9.1 or later and the migration to KRaft, and clusters in migration are not upgraded. Brokerium does not downgrade: nodes on different releases, as after an interrupted upgrade, go to the newest of them or later. |
| Java | The runtime that each agent reports: Kafka 3.x needs Java 11 or later, Kafka 4.x Java 17 or later. A runtime that the documentation of the line does not support, such as Java 21 for 3.8, is a warning. After installing another Java, restart `brokerium-agent`, which reads the Java version when it starts. |
| `metadata.version` | Kafka 4.x needs 3.3-IV3 or later: finalize on the current release first. |
| Release list | A release that the list lacks is a warning: if it does not exist, the download fails before any node restarts. |
| Known defects | Warnings for defects of the target and of the running release, with the releases that fix them (below). |

The table of Kafka lines behind these checks, 3.5 to 4.4, is part of each Brokerium release:

| Line | Java (supported) | `inter.broker.protocol.version` | `metadata.version` after finalizing |
| --- | --- | --- | --- |
| 3.5, 3.6 | 11 and later (11, 17) | 3.5-IV2, 3.6-IV2 | 3.5-IV2, 3.6-IV2 |
| 3.7, 3.8 | 11 and later (11, 17) | 3.7-IV4, 3.8-IV0 | 3.7-IV4, 3.8-IV0 |
| 3.9 | 11 and later (11, 17, 21) | 3.9-IV0 | 3.9-IV0 |
| 4.0, 4.1 | 17 and later (17, 21) | none: KRaft only | 4.0-IV3, 4.1-IV1 |
| 4.2, 4.3, 4.4 | 17 and later (17, 21, 25) | none: KRaft only | 4.2-IV1, 4.3-IV0, 4.4-IV2 |

Lines newer than the table are checked like the newest line of their major, with a warning; a new
major needs a newer Brokerium.

Known defects that plans warn about:

| Defect | Releases | Fixed in | Matters for |
| --- | --- | --- | --- |
| [KAFKA-15353](https://issues.apache.org/jira/browse/KAFKA-15353): a retried AlterPartition request carries an empty ISR | 3.5.0, 3.5.1 | 3.5.2, 3.6.0 | the running release and the target |
| [KAFKA-16583](https://issues.apache.org/jira/browse/KAFKA-16583): brokers upgraded to 3.7.0 fail to write the metadata image | 3.7.0 | 3.7.1, 3.8.0 | the target |
| [KAFKA-16814](https://issues.apache.org/jira/browse/KAFKA-16814): a broker does not start without `partition.metadata` | 3.7.0 | 3.7.1, 3.8.0 | the target |
| [KAFKA-16886](https://issues.apache.org/jira/browse/KAFKA-16886): partition reassignments fail after the upgrade to 3.7.0 | 3.7.0 | 3.7.1, 3.8.0 | the target |
| [KAFKA-19192](https://issues.apache.org/jira/browse/KAFKA-19192): old `bootstrap.metadata` files cannot be read | 4.0.0 | 4.0.1, 4.1.0 | the target |
| [KAFKA-20322](https://issues.apache.org/jira/browse/KAFKA-20322): transactions stay open while older brokers run | 4.2.0 | 4.2.1, 4.3.0 | the target |
| [KAFKA-20732](https://issues.apache.org/jira/browse/KAFKA-20732): tiered storage deletes data within retention after a leader election | 3.9.x, 4.0.0 to 4.0.2, 4.1.0 to 4.1.2, 4.2.0 to 4.2.2, 4.3.0, 4.3.1 | 4.3.2, 4.4.0 (4.0.3, 4.1.3, 4.2.3 when released) | both, for brokers with `remote.log.storage.system.enable=true` |
| [KAFKA-20979](https://issues.apache.org/jira/browse/KAFKA-20979): time index truncation is not flushed on clean shutdown | 4.1.0 to 4.3.1 | 4.3.2, 4.4.0 | both |

**The release list** comes from the directory listing of the mirror in `BROKERIUM_KAFKA_MIRROR`
when one is set ([internal mirror](install.md#kafka-releases-from-an-internal-mirror)), else, or
when the mirror has no listing, from https://archive.apache.org/dist/kafka/. The server reads it
when the Upgrade tab or a plan needs it and keeps it for a day; when neither answers, it uses the
list of releases built into it. The tab names the source below the form.

Through the API, `GET /api/v1/kafka-releases` returns the list and
`GET /api/v1/clusters/<cluster id>/upgrade-targets` the releases the nodes run and the checks of
every newer release, or of one with `?version=4.4.0` (see the [REST API](../../api/openapi.yaml)).

## Log directories

`move-log-dirs` (Brokerium Enterprise, feature `configuration`) changes the log directories of
one broker that Brokerium runs on an agent or Docker node, for example to spread it over a new
disk or to replace one: `addDirs` join its `log.dirs`; the replicas of the broker leave
`retireDirs`, which then leave `log.dirs`, and `emptyDirs`, which stay.

On the **Brokers** tab of an agent or Docker cluster, **Log directories** opens a form. Choose a
broker: the form lists the data directories that the agent of its node reports, with the data of
the broker in each directory of `log.dirs` and the free space, or says why the operation cannot
change the broker, such as an adopted node, an agent before 0.5.0 or an offline log directory.
Choose **Keep**, **Empty** or **Retire** for each directory of `log.dirs`, and **Add** for those
outside it; the directory that holds the metadata log can be emptied but not retired. To move
replicas between the directories the broker has, empty some of them and add or retire none: that
needs no restart. The form shows `log.dirs` afterwards, the data to move and the restarts, and
takes a throttle in MiB/s when replicas move. **Preview plan** shows the plan, and **Confirm and
start** runs it.

Through the API, plan it with `POST /api/v1/clusters/<cluster id>/operations` and confirm it on
its operation page:

```json
{"type": "move-log-dirs", "params": {"brokerId": 101, "addDirs": ["/data/disk3/kafka"], "retireDirs": ["/data/disk1/kafka"]}}
```

Directories to add are data directories of the host. When its agent does not report one yet, the
plan shows the install command that gives the host the directory and keeps its other settings
([running the install command again](install.md#running-the-install-command-again)), and the
operation waits until the agent reports it. The form offers only the directories that the agent
reports: run the install command with the new directory first, or plan through the API. Docker
nodes created from 0.5.0 on have two data volumes: `/var/lib/kafka/data`, in `log.dirs` from the
start, and `/var/lib/kafka/data-2`.

After a health gate, the plan runs these phases:

1. **Add**: write `log.dirs` with the new directories, format them and restart the broker, then
   check the health of the cluster.
2. **Move**: limit the moves on the broker with `replica.alter.log.dirs.io.max.bytes.per.second`
   (`throttleBytesPerSec`, 50 MiB/s by default) and move every replica of the broker off the
   retired and emptied directories with AlterReplicaLogDirs, the largest first, each to the kept
   directory with the most free space. It waits until those directories hold no replica of the
   broker and every partition of the broker is in sync, moving the replicas that Kafka places
   there meanwhile too, removes the limit in every case and checks the health of the cluster.
3. **Retire**: check that the retired directories hold no replica, write `log.dirs` without them,
   restart the broker and check the health of the cluster.

After a restart the preferred leaders are elected; emptying directories alone needs no restart.
The plan shows the data to move and refuses a move whose data does not fit into the free space
of the kept directories. Retired directories hold no Kafka data afterwards: the plan shows the
install command without them, after which the agent no longer uses them and they can be deleted
from the host. The volumes of Docker nodes stay until the node is deleted.

Several log directories with KRaft (JBOD, KIP-858) need Kafka 3.8.0 or later on the broker, where
they are production-ready (3.7 has them as early access, earlier releases not at all), and a
`metadata.version` of 3.7-IV2 or later ([finalize the upgrade](#upgrades) first).
ZooKeeper-based clusters, brokers that do not serve, offline log directories, adopted nodes and
agents before 0.5.0 are refused. The metadata log stays where it is: the metadata directory
(`metadata.log.dir`) is not retired, nor the first data directory of a combined node without one,
which holds the metadata log by which the quorum knows the controller.

The runbooks in [docs/runbooks](../runbooks/) show the same procedures with the Kafka CLI, and
[test/e2e](../../test/e2e) runs every scenario against the lab.
