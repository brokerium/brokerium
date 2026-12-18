# ADR 0028: Takeover of existing nodes

- Status: accepted
- Date: 2026-11-20, refined 2026-12-18 with the implementation

## Context

Existing Kafka nodes can be adopted: the agent starts with `--kafka-config`, Brokerium restarts and
upgrades them, but never writes their `server.properties`, and their own systemd unit keeps
running Kafka. Settings, listeners, security, the exporter and the upgrades of ZooKeeper-based
clusters all need Brokerium to own the configuration, the unit and the installation of a node.
Operators also want to leave tools such as hand edits and Ansible behind for these nodes.

## Decision

- **Import.** `takeover-nodes` plans per node: the agent reads the operator's `server.properties`,
  the unit that runs Kafka (`ExecStart`, `User`, `Environment`, `EnvironmentFile`), the JVM options
  of the running process including a JMX exporter javaagent, and the installed Kafka release. The
  server turns this into the node's part of the cluster configuration
  ([ADR 0025](0025-kafka-configuration.md)) and the listener model
  ([ADR 0026](0026-listeners-and-security.md)), keeping every key, and shows the rendered result
  next to the original as a diff.
- **Confirmation.** The operator confirms the diff by typing the cluster name. From then on
  Brokerium owns the file; the plan says that other tools must stop changing it.
- **Installation.** The agent installs the same Kafka release into its own directory, so the node
  runs exactly one Kafka version from a clean `libs` directory. Data directories stay where they
  are.
- **Unit switch.** One node at a time: stop the operator's unit, disable it, start
  `brokerium-kafka.service` with the rendered configuration, wait until the broker is back with
  every replica in sync and check the running process (PID and version), then the next node after
  the health gate. If the new unit does not come up, the step starts the old unit again and the
  operation stops. The install script grants the agent `stop`, `start`, `disable` and `enable` of
  the unit named in `BROKERIUM_AGENT_TAKEOVER_UNIT`.
- **After the takeover** a node is managed like a node Brokerium created: configuration changes,
  restarts and upgrades re-render its file, and `migrate-quorum` rewrites the static voters to
  bootstrap servers.
- **Edition.** Takeover is the Enterprise feature `node-takeover`. Adoption as it is stays in
  Community.

## Refinements

- **Agent.** The commands are InspectKafka, SwitchUnit and the takeover fields of InstallKafka
  and WriteConfig of [ADR 0027](0027-agent-commands-for-0-5.md), capability `takeover`. The
  inspection reads the JVM options from the command line of the process when its environment is
  closed to the agent. The plan inspects with a key pair it makes for this, and each node step
  inspects again with a new one: it stops when the SHA-256 of the file differs from the plan, and
  the secrets it opens are sealed into the security material of the cluster by node, which the
  configuration of the node gets sealed for its agent. Secrets of TLS and SASL are not kept.
- **Import.** Keys Brokerium owns go to their models and must agree with them: the node id and
  the role, the KRaft quorum (static voters must be the controllers Brokerium knows), the data
  directories the agent reports, and the listeners, which become the listener model of the cluster
  on its first takeover and must match it afterwards; a node binds to `0.0.0.0` or one of the
  addresses its agent reports and keeps the host it advertises. The first takeover of a cluster
  without nodes of Brokerium also records its release, quorum, cluster id, the heap of each role
  and the replication factor and minimum of in-sync replicas of the brokers. Every other key goes
  to the configuration: values every node of the first takeover has, and the catalog knows, to the
  whole cluster, every value that a node would otherwise render differently to the node, also on
  controllers and for static and unknown keys, where the configuration keeps it until it is
  changed. Where the configuration or a default of Brokerium would change what the file leaves to
  Kafka, the node keeps the default of Kafka from the catalog. Values the configuration sets
  already stay. A JMX exporter javaagent becomes the exporter of the cluster on its port when the
  cluster has none; other javaagents, `KAFKA_OPTS` and performance options are not kept, and the
  plan says so.
- **Limits.** Takeover needs the same release on every node, KRaft, the controller listener
  `CONTROLLER` and PLAINTEXT listeners: the keystores and users of TLS and SASL listeners do not
  move into the security material yet. Kafka must run as the account of
  `brokerium-kafka.service`, which owns its data directories.
- **Switch.** `takeover-nodes` is irreversible and planned per node in the order of rolling
  restarts; it saves the import first, then takes over one node per step with a health gate after
  each. A node whose operator stopped their own unit already restarts `brokerium-kafka.service`
  with the rendered configuration. The process check is the one of restarts: a new process with
  the release of the plan and no Kafka the agent does not run. After a failed switch the agent
  stops and disables `brokerium-kafka.service`, enables and starts the old unit and runs with the
  operator's configuration again, and the step waits for that Kafka before the operation stops.
- **Dashboard.** **Take over nodes** on the **Brokers** tab of a cluster with adopted nodes plans
  the operation for all of them or the chosen ones; the plan shows the two sides of every node,
  changes first, with the values of secrets hidden.

## Consequences

- Clusters installed by hand or by other tools can be managed entirely by Brokerium, one node at a
  time and without downtime.
- A failed switch leaves the node running on its old unit.
- Rolling the takeover back later means re-creating the operator's unit and configuration outside
  Brokerium.
