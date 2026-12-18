# ADR 0027: Agent commands for files, artifacts, host facts and autostart

- Status: accepted
- Date: 2026-11-20, refined 2026-12-18 with the implementation and the takeover commands
- Extends: [ADR 0009](0009-agent-protocol.md)

## Context

The agent runs a closed set of typed commands: install Kafka, write the configuration and the
heap, format the storage, start, stop, report the status, wipe the data. Configuration, security,
the JMX exporter, bounded log files and host checks need a few more, and secrets must stay
confidential even on the insecure agent transport ([ADR 0017](0017-agent-transport-behind-proxies.md)).
Hosts also need more than one data directory, a metadata directory and a log directory of their
own choice.

## Decision

- **Capabilities.** The agent announces what it supports in its hello message (`capabilities`,
  field 3): `sealed-files`, `artifacts`, `autostart` (only agents that run Kafka as a systemd
  unit), `host-facts`, `paths`, `logging`, `sealed-config` and `takeover` (again only agents with
  Kafka as a systemd unit). The server stores the capabilities it knows with
  the node and refuses a feature on a node whose agent lacks it, with an error that names the
  agent version it needs and asks to run the install command again.
- **Sealed payloads.** The agent creates an X25519 key pair in its state directory (`seal.key`,
  mode 0600) when it first starts and keeps it across restarts and enrollments; it announces the
  public key in every hello (`seal_public_key`, field 4). Secret payloads are encrypted for that
  key with HPKE (RFC 9180, base mode, DHKEM(X25519, HKDF-SHA256), HKDF-SHA256, AES-256-GCM, from
  the Go standard library) instead of a NaCl sealed box, and decrypted only by the agent. The
  HPKE info holds the node id, so a payload sealed for one node does not open on another one.
- **WriteFiles** (field 17 of `Command`). Writes files below the agent's managed directory for
  Kafka, `kafka/` in its state directory (mode 2750, group `kafka`): TLS material, JAAS files, the
  exporter configuration. Names are relative, made of parts of letters, digits, `.`, `_` and `-`
  that do not start with `.`, at most 1 MiB each; files are written atomically with mode `0640`
  and the group `kafka`; content is plain or sealed; `remove` deletes files no longer wanted. The
  logging configuration the agent writes itself is reserved.
- **InstallArtifact** (field 18) downloads a file with a SHA-256 checksum into
  `/opt/brokerium/artifacts/<kind>/<version>/`, from `<mirror>/<kind>/<version>/<file>` below
  `BROKERIUM_KAFKA_MIRROR` first, then from the publisher, with a stall timeout, an overall
  timeout and a size limit. Older versions stay until **RemoveArtifacts** (field 19), which keeps
  the versions it is given and the one `KAFKA_OPTS` uses. The status reports the installed
  artifacts. The first artifact is the Prometheus JMX exporter javaagent (`jmx-exporter`).
- **WriteConfig** also carries `kafka_opts` (field 3) for the javaagent: only a jar the agent
  installed, with a host, a port and a configuration file it wrote. Instead of `KAFKA_LOG4J_OPTS`
  it carries the limits of the log files (`logging`, field 4), and the agent writes the logging
  configuration and the option itself; and the `LOG_DIR` the server expects (`log_dir`, field 5).
  `agentcfg` validates them like the heap; they go to `kafka.env` of the static unit, to the unit
  an agent running as root writes, or to the environment of a child process.
- **Bounded logs.** Managed nodes get a logging configuration with the appenders and loggers of
  Kafka's default configuration of their line, rolled every hour: log4j2 for Kafka 4, whose
  rollover deletes rolled files by count and age (`IfAccumulatedFileCount`, `IfLastModified`),
  and log4j for 3.x, whose `DailyRollingFileAppender` deletes nothing, so the agent deletes the
  rolled files every five minutes. Limits default to 7 days and 100 files per log. They are part of
  the configuration of the cluster ([ADR 0025](0025-kafka-configuration.md), columns
  `log_max_age_days` and `log_max_files` of `kafka_configurations`), which the Enterprise feature
  `configuration` changes; Community clusters keep the defaults. `apply-configuration` restarts the
  nodes on Kafka 4 for a change, because log4j2 reads the limits when Kafka starts, and only writes
  the configuration of nodes on Kafka 3, whose agent applies them at its next deletion. Adopted
  nodes keep their own configuration.
- **Autostart.** `StartKafka` enables `brokerium-kafka.service` and `StopKafka` disables it
  first, on agents with the capability `autostart`; there is no separate command. The agent
  reconciles the unit when it starts, so hosts converted from earlier agents get it enabled. The
  install script grants exactly `systemctl enable` and `systemctl disable` of that unit besides
  start, stop and restart. After a reboot the agent starts Kafka of a unit that is not active
  before it enrolls or connects, so an expired certificate or a used join token does not keep
  Kafka down; a child process starts after the enrollment, since it ends with an agent that
  cannot enroll.
- **Takeover** ([ADR 0028](0028-takeover-of-existing-nodes.md)), capability `takeover`.
  **InspectKafka** (field 20 of `Command`, answered in `inspection`, field 6 of `CommandResult`)
  changes nothing: it reads the operator's `server.properties` (the one in the command line of
  the Kafka process, else in `ExecStart` of the unit, else `--kafka-config`, with the `--override`
  options of the command line) with its SHA-256, the unit (`systemctl show`: `ExecStart`, `User`,
  `Environment`, `EnvironmentFiles`, `FragmentPath`, the states and the main PID), the JVM options
  of the running process (from `/proc/<pid>/environ` when the agent may read it, else from the
  command line as `kafka-run-class.sh` assembles it, with its `-javaagent` options), the release
  in its `libs` and the data directories. Entries whose names hold a password, a secret, a key,
  credentials or JAAS settings are sealed for a key pair the server makes for the inspection
  (`seal_public_key`) or left out, and system properties and variables with such names lose their
  values. `InstallKafka` with `own_directory` (field 3) installs the release into the directory
  of the agent although the node runs it from the operator's installation, which it keeps until
  the switch; `WriteConfig` with `takeover` (field 7) writes the agent's own `server.properties`
  of an adopted node and never the operator's. **SwitchUnit** (field 21) stops and disables the
  operator's unit, records the takeover in the state of the agent and starts and enables
  `brokerium-kafka.service` with that file and release; the node keeps the data directories of the
  operator's configuration and is no longer adopted. With `rollback` it stops and disables
  `brokerium-kafka.service`, forgets the takeover and enables and starts the operator's unit; an
  empty `unit` restarts `brokerium-kafka.service` on an adopted node whose own unit the operator
  stopped already. The install script grants exactly `systemctl stop`, `start`, `disable` and
  `enable` of the unit in `BROKERIUM_AGENT_TAKEOVER_UNIT`, a service named with letters, digits
  and `_.@-` that is not one of Brokerium, and passes it to the agent. Its static unit starts Kafka
  with `${BROKERIUM_KAFKA_CONFIG}`, which `kafka.env` of the agent sets to the file it runs with.
  `WriteConfig` escapes backslashes in values, so that Kafka reads imported values unchanged.
- **Host facts.** The hello carries host facts (`host_facts`, field 18 of `NodeStatus`), and so
  does a later status or command result when the agent read them again: every five minutes and
  after installing, starting, stopping or wiping Kafka. They are the OS and kernel, memory, swap,
  transparent huge pages, `net.core.rmem_max`, `net.core.wmem_max`, `vm.max_map_count`,
  `vm.swappiness`, the open-file and process limits of the Kafka process, whether its unit is
  enabled, the Kafka jars in the installation it runs, the size and count of the files in the log
  directory and, in the status, the Java version, read again with them. The server keeps the
  latest facts apart from the status; the rules of the feature `problems` read the facts of the
  last hour, and keep the sizes of the log directory of that hour in memory to compare consecutive
  facts.
- **Paths.** The install script takes `BROKERIUM_AGENT_KAFKA_DATA_DIRS` (several data directories;
  `BROKERIUM_AGENT_KAFKA_DATA_DIR` stays), `BROKERIUM_AGENT_KAFKA_METADATA_DIR`,
  `BROKERIUM_AGENT_KAFKA_LOG_DIR` and `BROKERIUM_AGENT_KAFKA_DIR`, checks them like `agentcfg`,
  creates them for the `kafka` account and group and lets the agent unit write to them. The agent
  reports them (`paths`, field 16) with the disk use of every data and metadata directory
  (`directories`, field 17), formats and wipes all of them, and the server renders `log.dirs`,
  `metadata.log.dir` and `LOG_DIR` from what it reports. Nodes whose agents report nothing keep
  the defaults. `log.dirs` lists every reported data directory unless `move-log-dirs` chose some
  of them, which the node keeps (`nodes.log_dirs`, migration 0012): the operation adds reported
  directories, formats them and restarts the broker, moves its replicas between its directories
  with AlterReplicaLogDirs and retires directories with a second restart, behind health gates. It
  needs KRaft, Kafka 3.8.0 and `metadata.version` 3.7-IV2 (JBOD with KRaft, KIP-858). A host gets
  another directory from the install script run again, which keeps the identity and the token of
  the earlier install, so the plan shows a command without a token and waits for the agent to
  report the directory; Docker nodes have a second data volume, `/var/lib/kafka/data-2`, for it.
- **The exporter in WriteConfig.** Every `WriteConfig` of a node renders `kafka_opts` from the
  exporter of its cluster ([ADR 0024](0024-monitoring-through-prometheus.md)): it installs the
  artifact and writes the profile `jmx-exporter.yaml` first when the node does not report them,
  and leaves `kafka_opts` empty without an exporter, so a restart removes it.
- **Edition.** The commands serve both editions. Autostart and bounded logs are Community fixes;
  sealed payloads, files and artifacts are used by the Enterprise features `security` and
  `monitoring`; the checks on host facts belong to `problems`: duplicate Kafka jars, socket buffers
  above the kernel limits, growing log directories, old Java and kernels, autostart off,
  `vm.max_map_count` below the segments, swap and transparent huge pages. The variables of the
  install script are Community; choosing the directories of a host in the dashboard and through
  join tokens (`paths`, checked like the script) and `move-log-dirs` belong to `configuration`.

## Consequences

- Agents older than 0.5.0 keep working with the commands they know and ignore the new fields of
  `WriteConfig`; features that need the new ones say which agent version they need. Servers older
  than 0.5.0 ignore the new fields of the hello and the status.
- Existing hosts run the install script again to get the new sudo rules; until then their Kafka
  unit stays disabled and the agent starts Kafka after a reboot.
- Secrets never cross the transport in clear text, whatever the transport is.
