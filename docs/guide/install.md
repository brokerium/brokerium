# Installation

Brokerium is one server (`brokerium-server`: API, dashboard, operations engine) with a
PostgreSQL database, plus an optional agent (`brokerium-agent`) on Kafka hosts you want
Brokerium to manage at the node level.

It works with existing clusters from Apache Kafka 3.5.0, in KRaft or ZooKeeper mode, and creates
clusters from Kafka 4.2.0; what it offers depends on the mode and the versions of the brokers
([Kafka versions and modes](clusters.md#kafka-versions-and-modes)).

This guide installs the Community edition. Brokerium Enterprise installs the same way from its own
image and binaries and needs a license key; see [Editions and license keys](enterprise.md).

## Server

### Kubernetes with Helm

```bash
helm repo add brokerium https://charts.brokerium.kaufen
helm install brokerium brokerium/brokerium -n brokerium --create-namespace
kubectl -n brokerium get secret brokerium -o jsonpath='{.data.admin-password}' | base64 -d
kubectl -n brokerium port-forward svc/brokerium 8080:8080
```

The chart is also published as `oci://ghcr.io/brokerium/charts/brokerium`. Upgrade with
`helm repo update` and `helm upgrade brokerium brokerium/brokerium -n brokerium`.

Values worth setting (see the [chart README](../../deploy/helm/brokerium/README.md) and
[values.yaml](../../deploy/helm/brokerium/values.yaml)):

| Value | Purpose |
| --- | --- |
| `postgresql.enabled` | Bundled single PostgreSQL for evaluations (default). Set `false` and `database.url` for a managed database. |
| `secretKey`, `existingSecret` | The key that seals stored cluster credentials. Generated on install and kept on upgrades; back up the Secret. |
| `gateway.*` | Gateway API routes: an `HTTPRoute` for the dashboard with HTTPS at the gateway and a `TLSRoute` in passthrough mode for agents. Needs Gateway API 1.5 and Kubernetes 1.31 or later. |
| `loadBalancer.*` | A `LoadBalancer` service with the dashboard port, the agent port or both, and a host name for external-dns. |
| `publicURL`, `agents.endpoint` | The dashboard URL and the address agents dial. Derived from `gateway.*` or `loadBalancer.hostname` when empty. |
| `agents.insecure.*` | Plaintext listener (port 8444) and install command for [agents behind a TLS-terminating proxy](#agents-behind-a-tls-terminating-proxy). |
| `agents.kafkaMirror` | A mirror of the Kafka releases that agents try before the Apache mirrors ([details](#kafka-releases-from-an-internal-mirror)). |
| `rbac.strimzi` | ClusterRole for managing Strimzi clusters in the same Kubernetes cluster with the pod's service account. |
| `edition`, `license.*` | `enterprise` runs Brokerium Enterprise; `license.existingSecret` or `license.key` passes its license key. See [Editions and license keys](enterprise.md). |

The agent port (8443) uses mutual TLS with the server's own CA, so a proxy in front of it must
pass TLS through instead of terminating it; a proxy that terminates TLS needs the
[insecure agent transport](#agents-behind-a-tls-terminating-proxy). A dashboard with an HTTPS
Gateway and agents on virtual machines:

```yaml
gateway:
  create: true
  className: eg
  annotations:
    cert-manager.io/cluster-issuer: letsencrypt
  http:
    enabled: true
    hostname: brokerium.example.com
  agents:
    enabled: true
    hostname: agents.brokerium.example.com
```

Chart 0.2 removed the Ingress: use `gateway.http`, or an Ingress of your own in front of the
`brokerium` service. `service.type` and `service.grpcType` became `loadBalancer.*`.

The chart runs one replica with the `Recreate` strategy: the operations engine must not run
twice.

### Docker

```bash
docker run -d --name brokerium -p 8080:8080 -p 8443:8443 \
  -v brokerium-data:/var/lib/brokerium \
  -e BROKERIUM_ADMIN_PASSWORD=change-me \
  -e BROKERIUM_DATABASE_URL='postgres://brokerium:secret@db.example.com:5432/brokerium?sslmode=require' \
  bvaliev/brokerium-server:0.4.0
```

Keep `/var/lib/brokerium` on a volume or set `BROKERIUM_SECRET_KEY`: the server refuses to
start when the database was sealed with another key.

Images are published to Docker Hub as `bvaliev/brokerium-server` and `bvaliev/brokerium-agent`
for `linux/amd64` and `linux/arm64`, and Brokerium Enterprise as
`bvaliev/brokerium-server-enterprise` with the same tags. To build them from source, run
`make images VERSION=0.4.0` (add `EDITION=enterprise` for the Enterprise server image).

#### Docker clusters

The Docker installation can also create Kafka clusters as containers next to the server, for
evaluations and labs: **Add cluster → Create a cluster in Docker** (see
[Docker lab clusters](clusters.md#docker-lab-clusters)). Put the server and its database on the
Docker network `brokerium-lab` and give the server the Docker socket:

```bash
docker network create brokerium-lab
docker run -d --name brokerium-db --network brokerium-lab -v brokerium-db:/var/lib/postgresql \
  -e POSTGRES_USER=brokerium -e POSTGRES_PASSWORD=brokerium -e POSTGRES_DB=brokerium postgres:18-alpine
docker run -d --name brokerium --network brokerium-lab -p 8080:8080 -p 8443:8443 \
  -v brokerium-data:/var/lib/brokerium \
  -v /var/run/docker.sock:/var/run/docker.sock --group-add "$(stat -c %g /var/run/docker.sock)" \
  -e BROKERIUM_ADMIN_PASSWORD=change-me \
  -e BROKERIUM_DATABASE_URL='postgres://brokerium:brokerium@brokerium-db:5432/brokerium?sslmode=disable' \
  -e BROKERIUM_DOCKER_AGENT_ENDPOINT=brokerium:8443 \
  bvaliev/brokerium-server:0.4.0
```

- The server runs as the non-root user 65532, so it needs the group of the socket. On Linux that
  is the group of `/var/run/docker.sock` on the host, usually `docker`, whose id `stat -c %g`
  prints. On Docker Desktop (macOS and Windows) the socket appears in containers as `root:root`
  with mode 0660: use `--group-add 0`.
- Nodes are containers on `brokerium-lab`, and the server reaches them by their container names.
  Their agents connect to the server at `BROKERIUM_DOCKER_AGENT_ENDPOINT`, here the server
  container `brokerium` on the same network.
- `BROKERIUM_AGENT_ENDPOINT` stays the address that agents on other hosts dial, and it goes into
  the join commands of the **Nodes** page. To manage such hosts too, set it to a name of the
  Docker host they can reach, for example `-e BROKERIUM_AGENT_ENDPOINT=docker-host.example.com:8443`
  (the command publishes port 8443). The hosts of both endpoints are always in the certificate of
  the agent gateway.
- The first cluster pulls the lab node image `bvaliev/brokerium-agent:<version>-lab`. Clients on
  the Docker host reach the brokers at `localhost:<port base + broker id>`; the plan of the
  cluster shows the port base.
- The Docker socket gives control over the Docker host: whoever may create clusters in Brokerium
  can start containers there. Keep this setup for evaluations and labs.

`BROKERIUM_DOCKER_PROVIDER` decides whether the server offers Docker clusters; the default `auto`
offers them only in this setup. `GET /api/v1/server` reports whether it does and, if not, why.

### Binary

Release assets contain `brokerium-server-<os>-<arch>` with the dashboard built in, and
`brokerium-server-enterprise-<os>-<arch>` for Brokerium Enterprise.

### Licenses and notices

`THIRD_PARTY_NOTICES` lists the third-party software in Brokerium, the Go modules of the binaries
and the npm packages of the dashboard, with their versions, licenses and license texts; `NOTICE`
reproduces their notice files. Both come with `LICENSE` (and `LICENSE-enterprise` for Brokerium
Enterprise) in `/licenses` of every image and as assets of every release, covered by
`SHA256SUMS`. The dashboard shows the same files on the **Licenses** page, linked at the bottom of
the sidebar. The lab node image of Docker clusters also keeps the `LICENSE`, `NOTICE` and
`licenses/` of Apache Kafka in `/opt/kafka`.

### Configuration

| Variable | Default | Meaning |
| --- | --- | --- |
| `BROKERIUM_DATABASE_URL` | lab database | PostgreSQL connection string. |
| `BROKERIUM_SECRET_KEY` | generated into the data dir | 32 bytes, base64; seals credentials. |
| `BROKERIUM_DATA_DIR` | `.data/server` (`/var/lib/brokerium` in the image) | Holds the generated secret key. |
| `BROKERIUM_ADMIN_USERNAME`, `BROKERIUM_ADMIN_PASSWORD` | `admin`, none | First administrator, created when there are no users. |
| `BROKERIUM_HTTP_ADDR`, `BROKERIUM_GRPC_ADDR` | `:8080`, `:8443` | Dashboard and API; agent gateway. |
| `BROKERIUM_PUBLIC_URL` | `http://localhost:8080` | Used in links and agent install commands. |
| `BROKERIUM_AGENT_ENDPOINT` | `host.docker.internal:8443` | Address agents on hosts dial; it goes into the join commands of the **Nodes** page. |
| `BROKERIUM_AGENT_SERVER_NAMES` | `localhost,host.docker.internal,brokerium,brokerium-server` | Names in the gateway certificate; the hosts of `BROKERIUM_AGENT_ENDPOINT` and `BROKERIUM_DOCKER_AGENT_ENDPOINT` are always added. |
| `BROKERIUM_AGENT_PROXY`, `BROKERIUM_AGENT_NO_PROXY` | none | `HTTPS_PROXY` and `NO_PROXY` in the agent install command. |
| `BROKERIUM_AGENT_INSECURE_ADDR` | none | Plaintext listener of the insecure agent transport for a proxy that terminates TLS, for example `:8444` ([details](#agents-behind-a-tls-terminating-proxy)). |
| `BROKERIUM_AGENT_TRANSPORT` | `mtls` | Transport of the agent install command: `mtls`, or `insecure` with the listener and the endpoint below. |
| `BROKERIUM_AGENT_INSECURE_ENDPOINT` | none | `host:port` agents of the insecure transport dial, usually the proxy. |
| `BROKERIUM_AGENT_INSECURE_TLS` | `system` | How those agents connect to the proxy: `system` (TLS verified against the system CAs), `skip-verify` or `none` (plaintext). |
| `BROKERIUM_AGENT_CERT_LIFETIME` | `8760h` (one year) | Lifetime of agent certificates and the gateway certificate; they are renewed after two thirds of it. At least `1m`. |
| `BROKERIUM_KAFKA_MIRROR` | none | Base URL of a mirror of the Kafka releases that agents try before the Apache mirrors, for example `https://artifacts.example.com/kafka`; the server reads the releases that upgrades offer from its listing ([details](#kafka-releases-from-an-internal-mirror)). |
| `BROKERIUM_SECURE_COOKIES` | `false` | Set `true` behind HTTPS. |
| `BROKERIUM_SNAPSHOT_INTERVAL` | `15s` | How often clusters are polled. |
| `BROKERIUM_DOCKER_PROVIDER` | `auto` | Docker clusters: `auto` offers them only in the [Docker installation](#docker-clusters) (a Docker container outside Kubernetes that reaches the Docker API), `on` always (development with the server on the Docker host), `off` never. The Helm chart sets `off`. |
| `BROKERIUM_DOCKER_HOST`, `BROKERIUM_LAB_NETWORK`, `BROKERIUM_AGENT_IMAGE` | `unix:///var/run/docker.sock`, `brokerium-lab`, the lab node image of the release | Docker API, network and node image of [Docker clusters](clusters.md#docker-lab-clusters). |
| `BROKERIUM_DOCKER_AGENT_ENDPOINT` | `BROKERIUM_AGENT_ENDPOINT` | Address the agents in the nodes of Docker clusters dial, `brokerium:8443` in the [Docker installation](#docker-clusters). |
| `BROKERIUM_DEBUG` | `0` | `1` logs every API request. |
| `BROKERIUM_LICENSE` | none | License key of Brokerium Enterprise; takes precedence over a key added on the **License** page. The Community edition ignores it. |
| `BROKERIUM_LICENSE_FILE` | none | File that contains the license key, for example a mounted Secret; used when `BROKERIUM_LICENSE` is empty. |
| `BROKERIUM_PROMETHEUS_URL` | none | Prometheus that the Monitoring tab queries (Enterprise); takes precedence over the data source of the **Monitoring** page ([details](monitoring.md#data-source)). |
| `BROKERIUM_PROMETHEUS_USERNAME`, `BROKERIUM_PROMETHEUS_PASSWORD_FILE` | none | Basic authentication of that Prometheus: the username and a file with the password. |
| `BROKERIUM_PROMETHEUS_TOKEN_FILE` | none | File with a bearer token for that Prometheus, instead of basic authentication. |
| `BROKERIUM_PROMETHEUS_CA_FILE` | none | File with the PEM CA certificates of that Prometheus. |
| `BROKERIUM_METRICS_TOKEN`, `BROKERIUM_METRICS_TOKEN_FILE` | none | Bearer token, or a file that holds it, of `GET /metrics` (Enterprise); without one the endpoint is off ([details](monitoring.md#the-metrics-endpoint)). |

## Agents on virtual machines and bare metal

Agents let Brokerium create clusters, add, replace and remove brokers and controllers,
restart and upgrade nodes. They connect out to the server (no inbound port on the host),
authenticate with a one-time join token and then with a client certificate from the server's
own CA (or, [behind a TLS-terminating proxy](#agents-behind-a-tls-terminating-proxy), with
signed messages), and execute only typed commands (install a Kafka release with its SHA-512
checked, write the configuration, format storage, start, stop, report status; from 0.5.0 also
write files for Kafka and install artifacts such as the JMX exporter with their SHA-256 checked).

1. In the dashboard open **Nodes**, create a join token and copy the command:

   ```bash
   curl -fsSL https://brokerium.example.com/api/v1/agent/install.sh | \
     sudo BROKERIUM_AGENT_SERVER=brokerium.example.com:8443 BROKERIUM_AGENT_TOKEN=brk1.… sh
   ```

   A token can be used once, on any host. It may name the node and reserve it for a cluster;
   without a name the node is named after the host name the agent reports, with `-2`, `-3` and
   so on when that name is taken.
2. The script installs `/usr/local/bin/brokerium-agent`, writes `/etc/brokerium-agent.env`
   (mode 0600) and starts `brokerium-agent.service`, which runs as the `brokerium-agent`
   account, not as root. Kafka itself runs as `brokerium-kafka.service` under the `kafka`
   account, so restarting or upgrading the agent never stops Kafka, and the unit is enabled
   while the node runs, so Kafka [starts with the host](#kafka-starts-with-the-host). Hosts need
   systemd, sudo, Java 17 or later and `curl`.
3. The host appears on the **Nodes** page. When you create a cluster or add a node, you choose
   the hosts that run Kafka ([agent clusters](clusters.md#agent-clusters)); the names of the
   hosts do not matter.

Click the name of a host on the **Nodes** page for its details: the version of its agent and what
it supports, its [Kafka directories](#kafka-directories) with their disk use, the limits of the
[Kafka log files](#bounded-kafka-log-files) and the host facts that agents from 0.5.0 read when
they connect, every five minutes and after Kafka starts or stops: the operating system and kernel,
memory and swap, transparent huge pages, `net.core.rmem_max`, `net.core.wmem_max`,
`vm.max_map_count`, `vm.swappiness`, the open-file and process limits of the Kafka process,
whether its unit is enabled, the Kafka jars it runs, the size of its log files and the Java
version. The same data is in `GET /api/v1/nodes`, and with Brokerium Enterprise the
[problems](problems.md#rules) check them.

Every node has an **advertised host**: the address the listeners of its Kafka node advertise,
which clients, the other nodes and the server connect to. It starts as the host name the agent
reports, so that name must resolve in DNS, or you set another name or an IP address. A host whose
reported name is neither a DNS name nor an IP address, for example one with an underscore, can
run Kafka once you set its advertised host. Each node also has a **rack**, the `broker.rack` of a
broker on it unless the operation sets another one. Change the name, the advertised host and the
rack on the **Nodes** page or with the API (role operator; an empty `advertisedHost` goes back to
the reported host name):

```bash
curl -X PATCH https://brokerium.example.com/api/v1/nodes/<node id> \
  -H "Authorization: Bearer $TOKEN" -H 'X-Brokerium-Request: 1' -H 'Content-Type: application/json' \
  -d '{"advertisedHost": "kafka-17.example.com", "rack": "rack-a"}'
```

A new advertised host of a node that runs Kafka takes effect when the node is configured again,
by a rolling restart or a rolling upgrade, which also records the new bootstrap servers of the
cluster.

To install a host again, for example after a new operating system or when the agent certificate
expired, create a join token for its node (`{"nodeId": "<node id>"}` in
`POST /api/v1/join-tokens`) and run its command: the agent enrolls as the same node, with its
name, advertised host and role, and Kafka is not touched.

Installer variables: `BROKERIUM_AGENT_VERSION` (release tag), `BROKERIUM_AGENT_URL` (download
from your own mirror) with `BROKERIUM_AGENT_SHA256` (its expected checksum), the
[Kafka directories](#kafka-directories) below, and `BROKERIUM_AGENT_TRANSPORT`,
`BROKERIUM_AGENT_TLS` and `BROKERIUM_AGENT_CA_FILE` for
[agents behind a TLS-terminating proxy](#agents-behind-a-tls-terminating-proxy). Binaries from
GitHub releases are always checked against the `SHA256SUMS` of the release.

### Kafka directories

| Variable | Default | Kafka setting |
| --- | --- | --- |
| `BROKERIUM_AGENT_KAFKA_DATA_DIRS` | `/var/lib/kafka/data` | `log.dirs`: the data directories, separated by commas, for example one per disk (JBOD). |
| `BROKERIUM_AGENT_KAFKA_DATA_DIR` | | One data directory, the form of earlier releases, which keeps working. Set this or `BROKERIUM_AGENT_KAFKA_DATA_DIRS`, not both. |
| `BROKERIUM_AGENT_KAFKA_METADATA_DIR` | in the first data directory | `metadata.log.dir`: the KRaft metadata log, for example on a small, fast disk. |
| `BROKERIUM_AGENT_KAFKA_LOG_DIR` | `/var/lib/brokerium-agent/logs` | `LOG_DIR`: the log files of Kafka, such as `server.log`. |
| `BROKERIUM_AGENT_KAFKA_DIR` | `/opt/brokerium/kafka` | The Kafka releases the agent installs. |

```bash
curl -fsSL https://brokerium.example.com/api/v1/agent/install.sh | \
  sudo BROKERIUM_AGENT_SERVER=brokerium.example.com:8443 BROKERIUM_AGENT_TOKEN=brk1.… \
  BROKERIUM_AGENT_KAFKA_DATA_DIRS=/data/disk1/kafka,/data/disk2/kafka \
  BROKERIUM_AGENT_KAFKA_METADATA_DIR=/data/meta/kafka BROKERIUM_AGENT_KAFKA_LOG_DIR=/var/log/kafka sh
```

Directories are absolute paths of letters, digits and `._/@:+-` without `.` or `..` parts. Data
directories must not overlap; the metadata directory is one of them or apart from all of them;
the log directory and the Kafka directory are apart from the data and from each other. Data,
metadata and Kafka directories lie outside `/var/lib/brokerium-agent`, which the uninstall script
removes; a log directory in it is one of its entries. The script checks the directories before it
changes anything, creates them for the `kafka` account with the group `kafka`, lets the agent unit
write to them (`ReadWritePaths`) and writes them to `/etc/brokerium-agent.env`. A missing
directory, such as an unmounted disk, does not keep the agent from starting.

With Brokerium Enterprise (feature `configuration`), the **Add node** dialog of the **Nodes** page
takes these directories for the new host under **Kafka directories**: one data directory per disk,
the metadata directory, the Kafka log directory and the installation directory; empty fields keep
the defaults. The server checks them like the install script and adds their variables to the
command of the join token (`paths` of `POST /api/v1/join-tokens`). It answers `400 invalid_paths`
for directories the script would refuse and `403 license_required` without a license that
covers `configuration`. A token for an enrolled node (`nodeId`) is checked together with the
directories its agent reports, which the script keeps for empty fields. The Community edition takes
the same variables on the command line.

The agent reports its directories and the disk use of every data and metadata directory, and
Brokerium configures `log.dirs`, `metadata.log.dir` and `LOG_DIR` of the Kafka node on the host
from them, so Kafka writes where the agent formats storage, measures the disks and wipes data.
`log.dirs` lists every data directory the agent reports, or those that
[move-log-dirs](operations.md#log-directories) chose among them. Choose the directories before
the host runs Kafka, or change the data directories of a running broker with move-log-dirs
(Enterprise), which formats new directories and moves the replicas off those it retires: a node
whose directories change otherwise is configured with the new, empty directories at its next
restart and does not start. Agents before 0.5.0 report only
the first data directory, and agents before 0.3.2 none, so their nodes get `log.dirs` of that
directory or `/var/lib/kafka/data`; adopted nodes keep the directories of their own
`server.properties`.

### What the installer sets up

| Account or path | Owner and mode | Purpose |
| --- | --- | --- |
| `kafka` | system account without login | Runs Kafka. |
| `brokerium-agent` | system account without login, member of `kafka` | Runs the agent. |
| `/var/lib/brokerium-agent` | `brokerium-agent`, 0711 | Agent state: identity, client certificate and keys (0600, among them `seal.key`, the key that secrets for the agent are encrypted for), `server.properties`, `kafka.env`. Kafka writes its logs to `logs/` unless `BROKERIUM_AGENT_KAFKA_LOG_DIR` names another directory. |
| `/var/lib/brokerium-agent/kafka` | `brokerium-agent:kafka`, 2750 | Files the agent writes for Kafka, mode 0640, readable for the `kafka` group: the logging configuration and, for features that need them, configuration files and secrets. |
| `/opt/brokerium/kafka` (`BROKERIUM_AGENT_KAFKA_DIR`) | `brokerium-agent:kafka`, 0755 | Kafka releases the agent installed; `current` points at the active one. |
| `/opt/brokerium/artifacts` | `brokerium-agent:kafka`, 0755 | Artifacts the agent installed for Kafka, such as the Prometheus JMX exporter javaagent, one directory per kind and version, checked against their SHA-256. Older versions stay until Brokerium removes them. |
| `/var/lib/kafka/data` (`BROKERIUM_AGENT_KAFKA_DATA_DIRS`), the metadata directory | `kafka:kafka`, 2770 | Kafka data, the `log.dirs` and `metadata.log.dir` of the node. New files belong to the `kafka` group, through which the agent formats and wipes storage. A log directory outside the agent state gets the same owner and mode. |
| `brokerium-kafka.service` | root | `User=kafka`, `UMask=0007`, `LimitNOFILE=1000000`, `LOG_DIR`, and the heap, `KAFKA_OPTS` and the logging configuration from `kafka.env`; starts the release behind `current`. `SuccessExitStatus=143`: Kafka exits with 143 after a controlled shutdown, so a stopped node is inactive, not failed. Enabled while the node runs ([Kafka starts with the host](#kafka-starts-with-the-host)). |
| `brokerium-agent.service` | root | `User=brokerium-agent`, `SupplementaryGroups=kafka`, `ProtectSystem=full`, `ProtectHome=yes`, `PrivateTmp=yes`, `ReadWritePaths=` the agent state, the Kafka directories and the artifacts. `Restart=always` with `RestartPreventExitStatus=6`: an agent whose node was [deleted](#remove-an-agent) stays stopped. |
| `/etc/sudoers.d/brokerium-agent` | root, 0440 | The sudo rule below. |

The agent controls Kafka through one sudo rule (the path of `systemctl` is the one on the
host): it starts, stops and restarts the Kafka unit and enables and disables it, nothing else.

```text
Defaults:brokerium-agent !requiretty
brokerium-agent ALL=(root) NOPASSWD: /usr/bin/systemctl start brokerium-kafka.service, /usr/bin/systemctl stop brokerium-kafka.service, /usr/bin/systemctl restart brokerium-kafka.service, /usr/bin/systemctl enable brokerium-kafka.service, /usr/bin/systemctl disable brokerium-kafka.service
```

The script checks the rule with `visudo` and `sudo -l` before it relies on it. It stops
without changing the agent when sudo is not installed, when `visudo` rejects the rule or when
`/etc/sudoers` does not include `/etc/sudoers.d`. sudo cannot gain root when the no new
privileges flag is set, so the agent unit keeps `NoNewPrivileges=no` and avoids options that
imply it, such as `SystemCallFilter=`, `RestrictNamespaces=` or `PrivateDevices=`.

### Kafka starts with the host

`brokerium-kafka.service` is enabled while its node runs: the agent enables it when it starts
Kafka and disables it before it stops Kafka for Brokerium, for example when a broker is
decommissioned. A host that reboots therefore starts every node that ran and none that Brokerium
stopped, without waiting for the agent or the server. When the unit is not enabled, as on hosts
whose install script did not grant `enable` and `disable` yet, the agent starts Kafka itself after
a reboot, before it enrolls or connects, so an expired agent certificate, a used join token in
`/etc/brokerium-agent.env` or a server that is down never keeps Kafka down; it then enables the
unit. Agents that [run as root](#hosts-with-an-agent-running-as-root) run `systemctl` themselves;
Docker lab nodes run Kafka as a child of the agent, which starts it again when it starts.

Hosts installed before 0.5.0 lack the sudo rules for `enable` and `disable`. Run the install
command on them again ([below](#running-the-install-command-again)); until then Kafka starts and
stops as before, the agent logs that sudo refused to change the autostart, and the host facts
show the unit as `disabled`.

### Bounded Kafka log files

The logging configuration of the Kafka releases rolls `server.log`, `controller.log`,
`state-change.log`, `kafka-request.log`, `log-cleaner.log` and `kafka-authorizer.log` every hour
and never deletes the rolled files, which fill the disk of a node that runs for months. On the
nodes Brokerium manages, the agent writes a logging configuration for the Kafka line of the node
to `/var/lib/brokerium-agent/kafka` (`log4j2.yaml` for Kafka 4, `log4j.properties` for Kafka 3)
with the appenders and loggers of the default configuration of that line, and starts Kafka with it
(`KAFKA_LOG4J_OPTS`). Rolled files older than 7 days, and those beyond the newest 100 of each log,
are deleted: by log4j2 at every rollover on Kafka 4, and by the agent every five minutes on
Kafka 3, whose log4j does not delete files. The garbage collection log keeps the rotation of the
Kafka scripts. With Brokerium Enterprise, the [Configuration tab](configuration.md#kafka-logs)
changes both limits per cluster; without it, clusters keep the limits they were given.

The configuration takes effect when Brokerium configures a node: when it creates it, and at a
rolling restart or a rolling upgrade. Adopted nodes keep their own logging configuration, and so
do nodes whose agent is older than 0.5.0. The details of a node on the **Nodes** page show the
limits it applies, and its host facts the size and number of the files in its log directory.

### Running the install command again

Run the install command from the **Nodes** page on a host again to update its agent, to give it
the sudo rules and unit settings of a newer release (such as those for
[autostart](#kafka-starts-with-the-host) from 0.5.0) or to change its
[directories](#kafka-directories). The script keeps the identity of the agent, so the new join
token stays unused and the command also runs without one (`BROKERIUM_AGENT_TOKEN` then stays
that of the earlier install), keeps the directories of the earlier install unless variables give
others (an empty `BROKERIUM_AGENT_KAFKA_METADATA_DIR=` moves the metadata log back to the first data
directory), and restarts only the agent: a running Kafka keeps running and gets new unit settings
at its next restart, for example the next rolling restart.

### Hosts with an agent running as root

Agents installed by earlier versions of the script run as root and write the Kafka unit
themselves. Run the install command from the **Nodes** page on such a host again; the agent
keeps its identity, so the new join token stays unused. The script:

- stops the agent and gives its state and the Kafka releases to `brokerium-agent`;
- lets the `kafka` account open its data and log files to the `kafka` group;
- points `/opt/brokerium/kafka/current` at the release Kafka runs, writes the unit and the sudo
  rule above and starts the agent under its own account.

Kafka keeps running from the unit the root agent wrote until it restarts; should systemd
restart it, it starts the same release. Run a rolling restart afterwards to move Kafka to the
new unit. Directories Kafka creates before that restart stay closed to the group: run the
install command once more after the restart, so that the agent can wipe them.

### Agents behind an HTTP proxy

When hosts reach the server only through an HTTP proxy, pass `HTTPS_PROXY` (and `NO_PROXY`
for names that go direct) after `sudo`, which drops the variables of the caller:

```bash
HTTPS_PROXY=http://proxy.example.com:3128 curl -fsSL https://brokerium.example.com/api/v1/agent/install.sh | \
  sudo HTTPS_PROXY=http://proxy.example.com:3128 NO_PROXY=localhost,.internal \
  BROKERIUM_AGENT_SERVER=brokerium.example.com:8443 BROKERIUM_AGENT_TOKEN=brk1.… sh
```

The script downloads through the proxy and writes both variables to `/etc/brokerium-agent.env`,
so the agent and its Kafka downloads use it too. With `BROKERIUM_AGENT_PROXY` and
`BROKERIUM_AGENT_NO_PROXY` on the server (Helm: `agents.proxy.https` and
`agents.proxy.noProxy`) the command on the **Nodes** page contains them already.

The agent opens an HTTP CONNECT tunnel, so mutual TLS stays end to end. The proxy has to:

- allow CONNECT to the port of the agent gateway (Squid allows only 443 by default: add the port
  to `SSL_ports`, or publish the gateway on 443 with `loadBalancer` or `gateway.agents.port`);
- leave that connection uninspected (for Squid with SSL bump, `splice` it);
- resolve the name of the server; the agent does not resolve it itself.

Proxy URLs use `http://`, optionally with Basic credentials (`http://user:password@proxy:3128`).
A proxy that terminates TLS for the agent gateway needs the
[insecure agent transport](#agents-behind-a-tls-terminating-proxy) instead.

### Agents behind a TLS-terminating proxy

Some networks let agents reach the server only through a reverse proxy that terminates TLS, such
as OpenResty or nginx. The proxy shows its own certificate and keeps the client certificate of
the agent, so mutual TLS cannot work. The insecure agent transport
([ADR 0017](../adr/0017-agent-transport-behind-proxies.md)) authenticates every message instead
of the connection: the server signs its commands with the key of its CA, which the join token
pins, and the agent authenticates everything it sends with a secret that it received encrypted
at enrollment. The join token itself never crosses the proxy.

1. Start the server with the plaintext listener and let the install command offer the transport:

   ```bash
   BROKERIUM_AGENT_INSECURE_ADDR=:8444
   BROKERIUM_AGENT_TRANSPORT=insecure
   BROKERIUM_AGENT_INSECURE_ENDPOINT=agents.example.com:443
   ```

   With Helm, set `agents.insecure.enabled=true` and `agents.insecure.endpoint`; the chart adds
   the service port `grpc-insecure` (8444).

2. Point the proxy at port 8444 of the server, for example with OpenResty or nginx 1.25.1 or
   later:

   ```nginx
   server {
       listen 443 ssl;
       http2 on;
       server_name agents.example.com;
       ssl_certificate     /etc/nginx/tls/agents.example.com.crt;
       ssl_certificate_key /etc/nginx/tls/agents.example.com.key;

       location / {
           grpc_pass grpc://brokerium.internal:8444;
           grpc_read_timeout 1h;
           grpc_send_timeout 1h;
           client_body_timeout 1h;
       }
   }
   ```

   The command stream stays open as long as the agent runs; with these timeouts the proxy ends
   an idle stream after an hour at the earliest, and the agent reconnects at once.

3. Create a join token on the **Nodes** page and run its command on the host:

   ```bash
   curl -fsSL https://brokerium.example.com/api/v1/agent/install.sh | \
     sudo BROKERIUM_AGENT_TRANSPORT=insecure BROKERIUM_AGENT_TLS=system \
     BROKERIUM_AGENT_SERVER=agents.example.com:443 BROKERIUM_AGENT_TOKEN=brk1.… sh
   ```

`BROKERIUM_AGENT_TLS` (server: `BROKERIUM_AGENT_INSECURE_TLS`) sets how the agent connects to
the proxy: `system` verifies the certificate of the proxy against the system CAs and
`BROKERIUM_AGENT_CA_FILE` (a PEM file, for example with a corporate CA, outside `/home` and
readable by the `brokerium-agent` account, such as `/etc/brokerium-agent-ca.pem`), `skip-verify` accepts
any certificate, and `none` connects without TLS. None of them affects who can send commands,
which the signatures decide, only who can read them: the proxy and every segment without TLS see
commands, results and status in clear. Keep TLS up to the proxy and the plaintext port 8444 on a
network you trust.

Running the install command again with a new join token for the node (`nodeId`) switches an agent
between the transports without stopping Kafka; the credentials of the old transport stop working.
A join token without a node would enroll the host as a new node. Agents of the insecure transport
have no certificate to renew, and their secret does not expire: to replace it, enroll the node
again with a new join token for it. `HTTPS_PROXY` works with this transport too.

Where the proxy can stay out of the TLS connection, keep mutual TLS end to end instead:

- publish the agent port 8443 with a `LoadBalancer` service (`loadBalancer.ports: [grpc]` in the
  chart), announced for example with Cilium BGP or MetalLB;
- pass the TCP connection through the proxy with an nginx `stream` block instead of terminating
  TLS:

  ```nginx
  stream {
      server {
          listen 8443;
          proxy_pass brokerium.internal:8443;
      }
  }
  ```

- or route by SNI with TLS passthrough through a Gateway (`gateway.agents` in the chart).

### Kafka releases from an internal mirror

Agents download a Kafka release when Brokerium creates a node on the host or upgrades it to a
release the host does not have yet, from `dlcdn.apache.org`, `downloads.apache.org` and
`archive.apache.org` in this order. Set `BROKERIUM_KAFKA_MIRROR` (Helm: `agents.kafkaMirror`) to
the base URL of a mirror, and the server sends it with every install command: agents try the
mirror first and the Apache mirrors after it.

The mirror has the layout of the Apache mirrors: the archive of release `<version>` is
`<mirror>/<version>/kafka_2.13-<version>.tgz`. With
`BROKERIUM_KAFKA_MIRROR=https://artifacts.example.com/kafka`, Kafka 4.4.0 comes from
`https://artifacts.example.com/kafka/4.4.0/kafka_2.13-4.4.0.tgz`. A copy of
`https://downloads.apache.org/kafka/` works, and so does a repository in Artifactory or Nexus
that proxies it. The server refuses to start unless the URL uses `http` or `https` and has no
query or fragment.

Checksums keep coming from Apache: the agent checks every archive against
`https://downloads.apache.org/kafka/<version>/kafka_2.13-<version>.tgz.sha512`, or the same file
on `archive.apache.org` for older releases, never against a checksum from the mirror or the
server. Hosts therefore still need HTTPS access to one of these two hosts, directly or through
`HTTPS_PROXY`; the checksum files are small. An archive with another checksum fails the step.
When the mirror answers with an error or sends no data for a minute, the agent moves on to the
Apache mirrors.

The server reads the list of releases that upgrades offer from the directory listing at
`<mirror>/`, such as the `autoindex` page of nginx or the listing of a repository manager, and keeps
it for a day ([upgrades](operations.md#upgrades)). Without a mirror, or when the mirror has no
listing, it reads https://archive.apache.org/dist/kafka/; when neither answers, it uses the list of
releases built into it, so offline installations need no access for it.

Artifacts that features install next to Kafka, such as the Prometheus JMX exporter javaagent, come
from the same mirror first, as `<mirror>/<kind>/<version>/<file>`, then from their publisher:
`https://artifacts.example.com/kafka/jmx-exporter/1.7.0/jmx_prometheus_javaagent-1.7.0.jar`, then
the GitHub release of `prometheus/jmx_exporter`. Brokerium pins the SHA-256 of every version it
installs, and the agent refuses a file with another checksum.

### Adopting running nodes

Set `BROKERIUM_AGENT_KAFKA_CONFIG` to the node's `server.properties` and
`BROKERIUM_AGENT_PREINSTALLED` to its Kafka directory, and with Brokerium Enterprise
`BROKERIUM_AGENT_TAKEOVER_UNIT` to the systemd unit that runs Kafka, such as `kafka.service`, so
that Brokerium can [take the node over](clusters.md#takeover-of-adopted-nodes) later. The agent then never rewrites that
configuration and never formats storage; the server binds the node to the cluster from its
`meta.properties` (node id, role). Restarts and upgrades work; reconfiguration stays with
you. A node with `process.roles=broker,controller` becomes a
[combined node](clusters.md#combined-nodes). The agent reads that `server.properties`
and the `meta.properties` of the first log directory as `brokerium-agent`, so both must be
readable for the `kafka` group or for everyone. Agents on the brokers of a ZooKeeper-based
cluster report the exact Kafka release of their node; node operations need KRaft.

`BROKERIUM_AGENT_TAKEOVER_UNIT` names a service of letters, digits and `_.@-` that is not a unit of
Brokerium. The installer adds exactly `systemctl stop`, `start`, `disable` and `enable` of that unit
to the sudo rule of the agent, next to those of `brokerium-kafka.service`, and passes the unit to
the agent, which then announces the capability `takeover`. Run the install command again with the
variable on hosts adopted before; an empty value drops the unit again. The agent reads the unit
with `systemctl show` and the JVM options from the command line of the Kafka process, so the
operator's Kafka keeps running until the takeover switches the node.

### Remove an agent

Delete the node on the **Nodes** page, or with `DELETE /api/v1/nodes/<node id>` (role operator).
Brokerium refuses a node that runs a broker or a controller of a cluster, whether its agent is
connected or not: decommission it first (**Decommission** or **Replace** on the **Brokers** tab,
**Remove voter** on the **Controllers** tab), which stops Kafka on the host and releases the node. A
combined node is deleted once it left its cluster ([combined nodes](clusters.md#combined-nodes)).

Deleting the node ends the session of its agent. The agent logs that its node was deleted and
exits with status 6, which its unit lists in `RestartPreventExitStatus`: systemd does not start it
again and shows `brokerium-agent.service` as failed with `status=6/NOTCONFIGURED`. Every other
failure, such as a lost connection or a server restart, still makes the agent connect again. Agents
of the [insecure transport](#agents-behind-a-tls-terminating-proxy) stop only on an answer signed
by the server. Kafka on the host is left as it is.

The dashboard then shows the command that removes the agent from the host:

```bash
curl -fsSL https://brokerium.example.com/api/v1/agent/uninstall.sh | sudo sh -s -- --stop-kafka
```

The script removes `brokerium-agent.service`, `/usr/local/bin/brokerium-agent`, the sudo rule,
`/etc/brokerium-agent.env`, `/var/lib/brokerium-agent` (the identity of the agent and the
configuration and logs of Kafka) and the `brokerium-agent` account; the `kafka` account stays. It
prints what it removed, and running it again removes what is left.

| Option | Effect |
| --- | --- |
| `--stop-kafka` | Stops `brokerium-kafka.service` when it runs. Kafka runs from the configuration in the agent state, so without this option the script changes nothing while Kafka runs. The unit of Kafka is removed with the agent. |
| `--remove-kafka` | Removes the Kafka releases, `BROKERIUM_AGENT_KAFKA_DIR` of `/etc/brokerium-agent.env` (default `/opt/brokerium/kafka`), and the artifacts in `/opt/brokerium/artifacts`. |
| `--delete-data` | Deletes the Kafka data directories and the metadata directory, `BROKERIUM_AGENT_KAFKA_DATA_DIRS` or `BROKERIUM_AGENT_KAFKA_DATA_DIR` and `BROKERIUM_AGENT_KAFKA_METADATA_DIR` of `/etc/brokerium-agent.env` (default `/var/lib/kafka/data`). Once that file is gone, pass them after `sudo`: `sudo BROKERIUM_AGENT_KAFKA_DATA_DIRS=/data/disk1/kafka,/data/disk2/kafka sh -s -- --delete-data`. |

A log directory outside `/var/lib/brokerium-agent` stays, with the logs of Kafka in it.

Agents before 0.3.2 keep connecting after their node was deleted, and units written by earlier
install scripts restart a newer agent every five seconds; the uninstall script removes both.
