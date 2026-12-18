# Consumer groups and broker configs

The **Consumer groups** tab of a cluster lists its consumer and share groups with their state,
members and lag. The page of a group shows the committed offset, the end offset and the lag of
every partition, and the member that reads it.

## Resetting offsets

**Reset offsets** on the group page moves the committed offsets of one topic, or of some of its
partitions, to the earliest or the latest offset, to the first offset at or after a time, or to an
offset. The dry run shows the old and the new offset of every partition; apply commits them. Kafka
takes new offsets only from the members of a group while it has members, so a reset needs a group
without members: stop the consumers first. A share group moves the start offsets of its
share-partitions instead. Resets are recorded in the audit log as `group.reset-offsets`.

### Several topics, shifts and durations (Enterprise)

**Advanced reset** resets several topics, or every topic that the group has committed offsets of,
in one step, with more strategies:

- **Earliest offset**, **Latest offset** and **Time**, as above.
- **Duration back:** the first offset at or after the time that long ago, for example one hour.
- **Shift by records:** the committed offset of every partition moves back or forward by a number
  of records. Partitions without a committed offset are left alone.
- **Offset of one partition:** an offset in one partition of one topic.

New offsets stay between the start and the end of each log; the dry run marks the partitions where
that limited a shift or an offset as clamped. The dry run shows the old and the new offset and the
lag of every partition and how the total lag changes. Like the reset of one topic, applying needs a
group without members. Brokerium commits the offsets that the strategy gives at that moment and
records the offsets before the reset in the audit log (`group.reset-offsets`), so that a reset can
be undone. The API is `POST /api/v1/clusters/{id}/groups/{group}/offsets/reset` with `dryRun`.

## Deleting committed offsets (Enterprise)

A group keeps the committed offsets of topics it no longer reads, and their lag grows forever.
**Delete offsets** on the group page removes the committed offsets of whole topics or of chosen
partitions with Kafka's OffsetDelete, once you confirm with the group id. Consumers that read these
topics again start from their `auto.offset.reset` position.

Kafka keeps the offsets of the topics that a member of the group is subscribed to and marks their
partitions with GROUP_SUBSCRIBED_TO_TOPIC. The dialog names these topics, and the API answers 409
`group_subscribed` when Kafka deleted nothing because of that; the offsets of the other topics are
deleted while the group runs. Share groups delete the offsets of whole topics, and only without
members. Deletions are recorded in the audit log as `group.delete-offsets` with the deleted
offsets. The API is `DELETE /api/v1/clusters/{id}/groups/{group}/offsets?confirm=<group id>` with
the topics, and optionally their partitions, in the body.

## Broker configs

**Dynamic configs** in the menu of a broker on the **Brokers** tab lists the configuration of the
broker with the source of every value. Overrides set there are per-broker dynamic configs (source
"dynamic broker"); they take effect without a restart when Kafka supports it for the key, and are
recorded in the audit log as `broker.configs`.

### Cluster defaults (Enterprise)

**Cluster defaults** on the **Brokers** tab edits the cluster-wide dynamic broker configs: the
values of the default broker resource of Kafka (source "dynamic default broker", what
`kafka-configs.sh --entity-type brokers --entity-default` changes). Every broker uses them unless it
has a per-broker value, without a restart. The table lists the keys that brokers can change while
they run; keys without a cluster-wide value show the value of the broker that the list was read
from.

Kafka validates every change first. The dashboard then shows the validated change and applies it
once you confirm. Keys that brokers read only when they start, such as `log.dirs`, are refused as
read-only; keys that Kafka changes only per broker, such as `listeners`, are refused with the
message of Kafka. Kafka also stores keys it does not know, so the dialog warns about keys that the
brokers do not list. Changes are recorded in the audit log as `broker.default-configs`, without the
values of sensitive keys. The API is `GET` and `PATCH /api/v1/clusters/{id}/brokers/default/configs`;
`dryRun` stops after the validation.

The [Configuration](configuration.md) tab keeps cluster-wide values in the configuration of the
cluster instead, next to its static keys and with the defaults of the release. A value set here
stays until the configuration sets its key; applying the configuration then sets the key to the
configured value.
