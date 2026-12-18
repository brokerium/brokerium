# Rolling upgrade and finalization (scenario 8)

Validated on 2026-10-15: a Docker lab cluster with 3 controllers and 3 brokers went from Kafka
4.3.1 to 4.4.0 through Brokerium, then `metadata.version` was finalized from 4.3-IV0 to 4.4-IV2
(`share.version` 1 to 2). Records written before the upgrade were read back afterwards.
Automated as `TestRollingUpgrade` in [test/e2e/upgrade_test.go](../../test/e2e/upgrade_test.go).

## What Brokerium checks before it plans

The checks come from the compatibility table in `internal/kafkacompat`
([ADR 0029](../adr/0029-zookeeper-clusters.md), [upgrades](../guide/operations.md#upgrades)).

| Check | Rule | Source |
| --- | --- | --- |
| Current release | The releases that the agents report for their Kafka process, not the cluster settings; brokers without an agent count with the release their protocol versions tell. | [ADR 0029](../adr/0029-zookeeper-clusters.md) |
| Version order | The target is newer than the oldest release a node runs and not older than the newest one: Brokerium does not downgrade. | Kafka upgrade notes |
| Upgrade path | Kafka 4.x needs a KRaft cluster on 3.3 or later (upgrade to 3.9 first otherwise) and `metadata.version` 3.3-IV3 or later. ZooKeeper-based clusters reach 4.x only through 3.9.1 or later and the migration. | [Kafka upgrade notes](https://kafka.apache.org/40/getting-started/upgrade/), `MetadataVersion.java` |
| Java | Every agent reports its Java runtime; brokers and controllers of Kafka 3.x need Java 11 or later, of Kafka 4.x Java 17 or later. Runtimes that the line does not support are warnings. | [Kafka Java versions](https://kafka.apache.org/44/operations/java-version/) of each line |
| Known defects | The plan warns about defects of the target and of the running release, such as KAFKA-20979 in 4.1.0 up to 4.3.1 (no fix in 4.1.x and 4.2.x), and names the releases that fix them. Prefer 4.3.2 or 4.4.0. | [The defect table](../guide/operations.md#upgrades), the Apache Kafka issue tracker |
| Health | The health gate runs before the first node and after every node. | [ADR 0008](../adr/0008-operations-engine.md) |

## Order of steps

1. Health gate.
2. Download the release on every node first (SHA-512 checked against the checksum file of
   Apache), so a failed download stops the plan before any restart. Agents try
   `BROKERIUM_KAFKA_MIRROR` first when it is set
   ([internal mirror](../guide/install.md#kafka-releases-from-an-internal-mirror)).
3. For each node, controllers and combined nodes first and the quorum leader last, then
   brokers: write the configuration for the new version, stop gracefully, start on the new
   version, wait until the node is back (broker registered and unfenced with every replica in
   sync, controller caught up, a combined node both), health gate.
4. Save the new version in the cluster settings and run a preferred leader election.

`metadata.version` stays on the old level, so the binaries can still be rolled back to the
previous version.

## Finalization

`finalize-upgrade` raises every feature to the highest level all nodes support
(`metadata.version`, `share.version`, `group.version`, ...). It is irreversible and asks for the
cluster name. `kraft.version` is not touched there; a static quorum is migrated with
`migrate-quorum`.

In the dashboard: cluster page, tab **Upgrade**: choose one of the releases it offers, preview the
plan, confirm; after checking the cluster on the new binaries, press **Finalize** and type the
cluster name.

## Rollback

- Before finalization the previous release can still run on the same data, because
  `metadata.version` was not raised. Brokerium does not automate downgrades yet: a
  `rolling-upgrade` only accepts releases newer than the oldest node and not older than the
  newest one, so an interrupted upgrade can be finished but not reverted, and `rolling-restart`
  keeps each node on its active version. A downgrade operation is on the roadmap.
- After finalization `metadata.version` generally cannot be lowered without losing metadata;
  keep the new version or restore from backups.
