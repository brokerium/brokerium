# ADR 0029: ZooKeeper-based clusters: adoption, upgrades and the migration to KRaft

- Status: accepted
- Date: 2026-11-20

## Context

From 0.4.0 Brokerium watches ZooKeeper-based clusters from Kafka 3.5 ([ADR 0022](0022-kafka-versions-and-modes.md)).
Kafka 4.0 removed ZooKeeper, so such a cluster reaches the current releases only through a bridge
release: Kafka 3.9.1 or later with `inter.broker.protocol.version=3.9`, a migration of the metadata
to a KRaft quorum on dedicated controllers (KIP-866 does not migrate to combined nodes), then the
upgrade to 4.x. Each step is a rolling change of every broker, done by hand today.

## Decision

- **Adoption.** The agent reads `broker.id` from `server.properties` or from `meta.properties`
  version 0, and `zookeeper.connect`. Nodes get the role `zookeeper-broker` (a new value of the
  role check and of adoption), and the cluster stores the ZooKeeper connection string and the
  ZooKeeper client settings of its brokers (`zookeeper.ssl.*`, `zookeeper.set.acl`, the JAAS
  `Client` section, sealed). Managing them needs the takeover of
  [ADR 0028](0028-takeover-of-existing-nodes.md); the ZooKeeper ensemble itself stays outside
  Brokerium.
- **Releases and compatibility as data.** The server lists the Apache Kafka releases from the
  mirror or the archive (cached for a day, with a built-in list for offline installations). A
  compatibility table in `internal/kafkacompat` describes, per release line, the Java versions of
  brokers (3.x: 11 and 17; 4.x: 17 and later), the upgrade paths, the protocol and metadata
  versions and the known defects that the plans warn about (such as KAFKA-20979). The current
  version of a cluster comes from the versions its agents run, not from the settings.
- **Hints.** The Upgrade tab proposes the next targets in order: the latest patch of the current
  line; for ZooKeeper-based clusters the latest 3.9 release and then the migration; for KRaft
  clusters the next allowed line up to the latest 4.x. Each hint says why.
- **ZooKeeper upgrades in two passes.** `rolling-upgrade` of a ZooKeeper-based cluster first
  installs the new release with `inter.broker.protocol.version` pinned to the current value, one
  broker at a time with health gates, then raises the protocol version in a second rolling
  restart. Mixed versions are aligned before.
- **`migrate-zookeeper`.** The operator chooses three free agent hosts for the controllers (one
  for tests); node ids start at 3000 so that they cannot meet a `broker.id`. Phases, each with
  checks before it and health gates between nodes:
  1. Controllers: format the first one `--standalone` with the cluster id of the ZooKeeper
     cluster, start it with `zookeeper.metadata.migration.enable=true`, `zookeeper.connect` and the
     inter-broker listener of the brokers, then add the other two as voters (dynamic quorum).
  2. Brokers into migration mode: one by one with the controller quorum, the controller listener
     and the migration flag; the protocol version stays 3.9. The migration starts after the last
     broker.
  3. Wait until the migration completes: `ZkMigrationState` from the JMX exporter that Brokerium
     installs on the controllers, and the line "Completed migration of metadata from Zookeeper to
     KRaft" in the log of the active controller.
  4. Brokers into KRaft mode: `process.roles=broker`, `node.id` instead of `broker.id`, no
     ZooKeeper settings, `StandardAuthorizer` instead of `AclAuthorizer`.
  5. Finalize: the controllers leave migration mode one by one. This step is irreversible and needs
     the cluster name typed; the plan suggests waiting some days in phase 4 first.

  Until phase 5 the operation can be cancelled: Brokerium rolls the brokers back to ZooKeeper mode
  and stops the controllers, and shows the `zookeeper-shell.sh` commands of the Kafka procedure for
  the controller epoch, `/controller` and `/migration`, because it has no ZooKeeper client.
- **After the migration** the cluster is a KRaft cluster with dedicated controllers: the usual
  upgrade to 4.x and `finalize-upgrade` follow, and the problems tell when ZooKeeper is no longer
  used and can be turned off.
- **Edition.** Adoption of ZooKeeper-based brokers, their upgrades and the migration are the
  Enterprise feature `zookeeper`; upgrade hints for KRaft clusters belong to `node-takeover`.

## Consequences

- A ZooKeeper-based cluster on 3.5 reaches the latest 4.x in Brokerium without downtime, with
  three more hosts during and after the migration.
- The revert during a migration still needs the operator in ZooKeeper.
- The compatibility table grows with every Kafka release.

## Amendment 2026-12-18: the compatibility table, the release list and the current release

The KRaft part ships first, for `rolling-upgrade` of agent, Docker and Strimzi clusters; the
two-pass upgrade of ZooKeeper-based clusters follows with their adoption.

- **The table** in `internal/kafkacompat` has one entry per line from 3.5 to 4.4, from the Java
  version page of the documentation and `MetadataVersion.java` of each line:
  - Java: brokers and controllers of 3.x need 11 or later, of 4.x 17 or later. The supported
    runtimes are 11 and 17 up to 3.8, with 21 from 3.9; 17 and 21 for 4.0 and 4.1, with 25 from
    4.2. The documentation of 3.x also names Java 8, deprecated since Kafka 3.0, which Brokerium
    does not upgrade onto. A runtime below the minimum of the target refuses it; one that its line
    does not support is a warning.
  - `inter.broker.protocol.version` of the lines with ZooKeeper mode (3.5-IV2 to 3.9-IV0), the
    latest production `metadata.version` of every line (3.5-IV2 to 4.4-IV2) and the lowest one its
    brokers start with: 3.3-IV3 from 4.0 on.
  - Paths: any later release of the same or a later line in one rolling upgrade. KRaft clusters
    reach 4.x from 3.3 on; ZooKeeper-based clusters only through 3.9.1 or later and the migration;
    clusters in migration and downgrades are refused. Lines newer than the table get the
    requirements of the newest line of their major with a warning; an unknown major is refused.
  - Known defects: defects of brokers and controllers that restarts and upgrades meet or that lose
    data, with the affected releases, the releases that fix them, whether only the target of an
    upgrade meets them, and the broker setting without which a cluster is not exposed (tiered
    storage): KAFKA-15353, KAFKA-16583, KAFKA-16814, KAFKA-16886, KAFKA-19192, KAFKA-20322,
    KAFKA-20732 and KAFKA-20979.
- **The release list** comes from the directory listing of the mirror when one is set, else, or
  when the mirror has no listing, from the archive; a fetched list is kept for a day, a failed fetch
  is tried again after an hour while a list fetched before stays in use, and without either the
  server uses the releases built into it. Only releases from 3.5.0 count.
- **The current release** of a node is the release of the Kafka process that its agent reports,
  else its active release. The brokers of the view count where no agent reports, and decide for
  clusters without agents; Strimzi clusters take the release of their `Kafka` resource. Brokers
  without an agent of the cluster are named in the plan, which does not reach them. Nodes on
  different releases, as after an interrupted upgrade, go to the newest of them or later. When
  every node runs the target already and the settings name another release, the plan only records
  the target in the settings, the release of nodes added later.
- **API and edition.** `GET /api/v1/kafka-releases` and `GET /api/v1/clusters/{id}/upgrade-targets`,
  with the checks of `rolling-upgrade` for every newer release, are Community: they make the
  existing upgrade correct ([ADR 0016](0016-editions-and-license-keys.md), amendment 2026-11-20).
  The Upgrade tab offers only the releases they allow and says why it does not offer newer ones.

## Amendment 2026-12-18: upgrade hints of KRaft clusters

- **Order.** The hints of a KRaft cluster are the latest release of the newest line that its nodes
  run, then the latest release of Kafka 4.x, which KRaft clusters from 3.3 on reach in one rolling
  upgrade without the lines between. When the cluster cannot be upgraded to that release yet, the
  newest release of a later line that it can be upgraded to comes before it, and the 4.x hint is
  marked blocked with the problems of the target as what to do first. Nodes on different releases
  get the latest release of the newest line first, which brings every node to one release.
- **Reasons.** Every hint names its line, the defects of the running release that it fixes, the
  Java runtimes that the agents report against what its line needs and supports, and the known
  defects of the release as warnings. Clusters without agents get hints from the release that
  their brokers tell through their protocol versions, with a caution.
- **Seam.** The hints follow the mode of the cluster: ZooKeeper-based clusters get a note until the
  feature `zookeeper` adds their hints (the latest 3.9 release, at least 3.9.1, then the
  migration) next to their adoption and two-pass upgrade; clusters in migration get hints once it
  is finished.
- **API and edition.** `GET /api/v1/clusters/{id}/upgrade-hints` in `ee/upgradehints`, from the
  report of `GET /api/v1/clusters/{id}/upgrade-targets`, and a section of the Upgrade tab through
  the dashboard extension point `upgradeSections`, both behind `node-takeover`.
