# Editions and license keys

Brokerium comes in two editions, both built from this repository
([ADR 0016](../adr/0016-editions-and-license-keys.md)):

- **Community** is everything outside `ee/` and `web/src/ee/`: free under the
  [PolyForm Shield License](../../LICENSE), including in production and for any number of
  clusters.
- **Enterprise** is the Community edition plus paid features. Their code lives in `ee/` and
  `web/src/ee/` under the [Brokerium Commercial License](../../ee/LICENSE): production use needs a
  subscription and a license key, evaluation and testing do not.

The Community binaries and images contain none of the Enterprise code, and features that were free
in a published version never move to Enterprise.

From 0.4.0, new features are part of Enterprise. The Community edition keeps everything published
up to 0.3.1 and keeps receiving bug fixes, license compliance and corrections that make existing
features behave correctly and safely.

## Enterprise features

| Feature | What it adds |
| --- | --- |
| Message tools | Delete records and empty topics, search, export and copy messages ([Topics and messages](messages.md)). |
| Monitoring | Charts of broker, topic and JVM metrics from your Prometheus on every cluster, and a Prometheus endpoint with the health, lag and traffic of all clusters. The JMX exporter installed on the nodes Brokerium runs, with a service discovery for Prometheus ([Monitoring](monitoring.md)). |
| Problems | Rules that find risks in the replication, the placement, the broker settings, versions and listeners of clusters, and in the hosts of agent nodes (kernel settings, Java, Kafka jars, log files, autostart), with explanations and planned fixes such as changing the replication factor ([Problems](problems.md)). |
| Configuration | The Kafka configuration of a cluster with the defaults and documentation of its release, checked against the catalog of the release and changed through plans: dynamic keys without a restart, static keys and the heap with a rolling restart, and the limits of the Kafka logs; new agent and Docker clusters that start with every setting and a cluster id of your choice; defaults and documentation in the configuration tables of brokers and topics ([Kafka configuration](configuration.md)). The Kafka directories of a new host in the Add node dialog and moving the replicas of a broker between its log directories ([Kafka directories](install.md#kafka-directories), [log directories](operations.md#log-directories)). Consumer group tools: delete committed offsets, reset several topics at once, also by a shift or a duration; cluster-wide dynamic broker defaults; preferred leader election for one topic ([Consumer groups and broker configs](groups-and-configs.md)). |
| Node takeover | Takes over adopted nodes one at a time: imports their `server.properties`, unit and JVM options with the JMX exporter into the configuration, the listeners and the settings of the cluster, shows the rendered result next to the original, installs the same Kafka release into the directory of the agent and switches each node from the operator's unit to `brokerium-kafka.service` behind health gates, starting the old unit again when the new one does not come up ([takeover of adopted nodes](clusters.md#takeover-of-adopted-nodes)). |
| Security | New agent and Docker clusters with listeners, ports and bind addresses of your choice, TLS with certificates from the Kafka CA of the installation or your own, renewed and loaded without a restart, SASL with SCRAM and PLAIN users, ACLs that apply to authenticated clients, and the connection of Brokerium on the secure listener ([Listeners, TLS and SASL of created clusters](security.md#listeners-tls-and-sasl-of-created-clusters)). |

The **License** page of the dashboard lists these features in both editions and shows which ones
the license covers.

Planned for the next releases:

| Release | Features |
| --- | --- |
| 0.5.0 | Moving running clusters to other listeners, takeover of existing nodes. |
| 0.6.0 | ZooKeeper-based clusters: adoption, upgrades with hints and the migration to KRaft. |

## Install Brokerium Enterprise

Enterprise has its own image and binaries and takes the same configuration as Community. Both
editions use the same database, so moving from Community to Enterprise only replaces the image or
the binary.

- **Docker:** `bvaliev/brokerium-server-enterprise`, with the tags of `bvaliev/brokerium-server`.
- **Binary:** the release assets `brokerium-server-enterprise-<os>-<arch>`, listed in `SHA256SUMS`.
- **Helm:** `edition: enterprise`, see [below](#add-the-license-key).
- **From source:** `make build EDITION=enterprise` builds `bin/brokerium-server-enterprise` with the
  Enterprise dashboard, `make images EDITION=enterprise` the image.

## Add the license key

The server uses the first key it finds:

1. `BROKERIUM_LICENSE`: the key itself;
2. `BROKERIUM_LICENSE_FILE`: a file that contains the key, for example a mounted Secret;
3. the key stored in the database through the **License** page.

On the **License** page administrators paste the key and save it. The server verifies the key
first and refuses keys that do not verify, expired or are not valid yet. A key from the environment
or a file takes precedence and cannot be replaced or removed in the dashboard: change the variable
or the file and restart the server. The audit log records `license.update` and `license.delete`,
never the key itself. The API offers the same through `GET`, `PUT` and `DELETE /api/v1/license`
(see the [REST API](../../api/openapi.yaml)).

With Docker, pass `-e BROKERIUM_LICENSE="$(cat license.key)"`, or mount the file and set
`BROKERIUM_LICENSE_FILE`. With the Helm chart, keep the key in a Secret:

```bash
kubectl -n brokerium create secret generic brokerium-license --from-file=license=./license.key
helm upgrade --install brokerium brokerium/brokerium -n brokerium \
  --set edition=enterprise --set license.existingSecret=brokerium-license
```

`license.key` stores the key in the chart's Secret instead. After changing an existing Secret,
restart the server with `kubectl -n brokerium rollout restart deployment/brokerium`.

## States and the grace period

| State | Meaning | Enterprise features |
| --- | --- | --- |
| none | There is no license key. | Locked |
| valid | Between the start and the expiry of the key. | Work |
| grace | For the grace days of the key after its expiry; the dashboard warns. | Work |
| expired | After the grace period. | Stopped |
| invalid | The key does not verify, belongs to another edition or is not valid yet. | Locked |

The server evaluates the state at startup, when a key is stored and every hour, and logs every
change. The sidebar of the dashboard marks the **License** page during the grace period and when
the license expired or is invalid.

## What stops after expiry

After the grace period the routes of Enterprise features answer 403 `license_required`, and
Enterprise operations can no longer be planned or started. Nothing in Community changes, and
Enterprise operations that already run can still finish or be cancelled. Clusters created with
TLS and SASL keep their listeners, and Brokerium keeps renewing their certificates. A renewed key
unlocks the features as soon as it is stored, or after a restart when it comes from the
environment or a file.

## Offline verification and no telemetry

A license key is the text `brk-lic-1.<payload>.<signature>`: the payload holds the signed claims
(license id, customer, features, start, expiry and grace days) as base64url JSON, the signature is
an Ed25519 signature over the prefix and the payload. The server verifies the key with public keys
built into the Enterprise binary, so it works in air-gapped networks. Brokerium never reports usage
and contacts no one to check a key.

## The commercial license

The [Brokerium Commercial License](../../ee/LICENSE) allows reading, evaluating and testing the
Enterprise code. Production use needs a subscription, and removing or bypassing the license checks
is not allowed. For subscriptions see [brokerium.kaufen/enterprise](https://brokerium.kaufen/enterprise/)
or write to [licensing@brokerium.kaufen](mailto:licensing@brokerium.kaufen); the plain-language
summary is in [LICENSING.md](../../LICENSING.md).
