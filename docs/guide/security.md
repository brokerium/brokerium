# Security

## Users and roles

Local users with argon2id password hashes and one of three roles:

| Role | Can |
| --- | --- |
| viewer | read everything, including the audit log |
| operator | plus change clusters: topics, configs, ACLs, SCRAM, quotas, groups, messages, operations |
| admin | plus manage users, the license key and delete clusters |

Sessions are random tokens stored as SHA-256 hashes, sent as an `HttpOnly`, `SameSite=Lax`
cookie (set `BROKERIUM_SECURE_COOKIES=true` behind HTTPS) or as `Authorization: Bearer`.
A new password or a disabled account ends the user's other sessions.
Every request other than GET must carry the `X-Brokerium-Request` header, which browsers do
not add to cross-site requests. Responses set a strict `Content-Security-Policy`,
`X-Frame-Options: DENY`, `X-Content-Type-Options: nosniff` and `Referrer-Policy: same-origin`.

After five failed logins for the same user from the same address, Brokerium refuses further
attempts for 30 seconds, doubling up to 15 minutes, and logs every failed login.

SSO, per-cluster roles and audit export are planned for
[Brokerium Enterprise](enterprise.md) (see the [roadmap](../ROADMAP.md)).

## Credentials of clusters

Passwords, client keys, AWS keys, OAuth tokens and kubeconfigs are sealed with AES-256-GCM
using the server's secret key (`BROKERIUM_SECRET_KEY` or `<data dir>/secret.key`) and are
never returned by the API. Back up the key together with the database.

## Agents

- An agent enrolls with a one-time join token (`brk1.<secret>.<CA fingerprint>`, valid for one
  hour by default). It checks the server's CA against the fingerprint in the token, so a
  token cannot be replayed against another server.
- The server signs a client certificate for the agent from its own CA; afterwards the agent
  connects with mutual TLS 1.3.
- The agent executes a closed set of typed commands. There is no shell and no arbitrary file
  access. Kafka releases are downloaded from Apache, or first from the mirror the server sets
  with `BROKERIUM_KAFKA_MIRROR`, and checked against the SHA-512 published on
  `downloads.apache.org` (`archive.apache.org` for older releases), never against a checksum
  from the server or the mirror. Artifacts such as the JMX exporter javaagent are checked against
  the SHA-256 that the server pins for their version.
- What the agent accepts from the server: Kafka versions in the `x.y.z` form; properties for
  `server.properties` whose names consist of letters, digits, `.`, `_` and `-` and whose values
  contain no control characters; heap options made only of `-Xms<size>` and `-Xmx<size>`;
  `KAFKA_OPTS` only as `-javaagent:<jar>=<host>:<port>:<file>` with a jar the agent installed
  and a configuration file it wrote; files only below its directory for Kafka
  (`/var/lib/brokerium-agent/kafka`), with names of letters, digits, `.`, `_` and `-` in parts
  that do not start with `.`, up to 1 MiB each. The server checks the same rules when cluster
  settings are saved and before it sends a command, so neither an operator nor a server can add
  lines to `server.properties`, the systemd unit or its environment file, pass other JVM options
  or write files elsewhere.
- Agents from 0.5.0 create an X25519 key pair in their state (`seal.key`, mode 0600) and announce
  the public key when they connect. Secrets for Kafka, such as TLS keys and JAAS files, are
  encrypted for that key with HPKE (RFC 9180: X25519, HKDF-SHA256, AES-256-GCM) and opened only by
  the agent, so they never cross the agent transport in clear text, not even the
  [insecure transport](#agents-behind-a-tls-terminating-proxy) behind a proxy. The encryption
  names the node, so a payload for one node does not open on another.
- To find the Kafka process it runs and Kafka processes it does not run, the agent reads the
  command lines of the processes on the host from `/proc`. It reports only the process id, start
  time, Kafka version and user of Kafka brokers and controllers (main class `kafka.Kafka`).
- On hosts the agent runs as the `brokerium-agent` account and Kafka as `kafka`; neither runs
  as root. The agent reaches Kafka in three ways:
  - sudo, with a rule in `/etc/sudoers.d/brokerium-agent` that allows `systemctl start`, `stop`,
    `restart`, `enable` and `disable` of `brokerium-kafka.service` and nothing else, not even
    `daemon-reload`;
  - the files it owns: its state with the client key and the seal key (mode 0600) in
    `/var/lib/brokerium-agent`, `server.properties`, the files for Kafka in its `kafka`
    directory (mode 0640, group `kafka`), the Kafka releases in `/opt/brokerium/kafka` and the
    link `current` to the active one, the artifacts in `/opt/brokerium/artifacts`, and
    `kafka.env` with the heap, `KAFKA_OPTS` and the logging configuration, which systemd reads
    and which pass the same checks as the configuration;
  - the `kafka` group: the data and metadata directories are `kafka:kafka` with mode 2770 and
    Kafka runs with `UMask=0007`, so the agent formats and wipes storage without root.

  The units and the sudo rule belong to root and are written only by the install script, so
  the agent cannot change which account Kafka runs as or what else systemd starts. It can act
  as the `kafka` account, since it installs the releases Kafka runs, but it cannot gain root.
  The agent unit uses `ProtectSystem=full`, `ProtectHome=yes` and `PrivateTmp=yes` and keeps
  `NoNewPrivileges=no`, which sudo needs.
- Hosts installed by earlier versions run the agent as root until the install command runs on
  them again (see [Installation](install.md#hosts-with-an-agent-running-as-root)). An agent
  running as root writes the Kafka unit itself; in lab containers the agent runs Kafka as its
  child process.
- The join token lives in `/etc/brokerium-agent.env` (mode 0600), which only systemd reads.
- The install script checks the agent binary against the `SHA256SUMS` of its release.
- Agent certificates and the certificate of the agent gateway are valid for
  `BROKERIUM_AGENT_CERT_LIFETIME` (one year by default). After two thirds of the lifetime the
  agent creates a new key and requests a new certificate over its mutual TLS connection; the
  connection and Kafka keep running, and the next connection uses the new certificate. The
  certificate the renewal was requested with stays valid until the agent connects with the new
  one, so a lost response does not lock the agent out. The server replaces its own gateway
  certificate the same way.
- The **Nodes** page shows when each agent certificate expires. A certificate that was not
  renewed in time (within 30 days of its expiry, or a sixth of a short lifetime) is a warning
  in the health of its cluster, an expired one is critical. Agents older than 0.2.0 do not
  renew: upgrade them before their certificates expire.
- An agent with an expired certificate cannot connect. Run the install command with a new
  join token for its node (`nodeId`) or its node name on the host: the agent enrolls again as
  the same node and Kafka is not touched.

### Agents behind a TLS-terminating proxy

A proxy that terminates TLS breaks the CA check of the join token and mutual TLS. With
`BROKERIUM_AGENT_TRANSPORT=insecure` the agent trusts the connection for nothing and the
messages carry the authenticity instead ([ADR 0017](../adr/0017-agent-transport-behind-proxies.md),
[setup](install.md#agents-behind-a-tls-terminating-proxy)):

- Enrollment: the agent proves the join token with an HMAC keyed by the hash the server stores
  for the token, so the token secret never leaves the host. The proof covers a new X25519 key of
  the agent; the server answers with a random 32-byte node secret encrypted to that key
  (X25519, HKDF-SHA256, AES-256-GCM) and signed with its CA key, and the agent checks the CA
  against the fingerprint in the token. A proof that does not match leaves the token valid; a
  used token cannot be redeemed again.
- The server keeps the node secret sealed with its secret key, like cluster credentials; the
  agent keeps it in `/var/lib/brokerium-agent/node.secret` (mode 0600).
- Sessions: agent and server each contribute a random nonce, and the agent's hello must be less
  than five minutes old. Every command carries a sequence number and an ECDSA P-256 signature of
  the CA over the node, both nonces, the number and the command; every message of the agent
  carries an HMAC with the node secret over the same fields. The agent executes only commands
  that verify, the server uses results and status only after they verify, and any failure ends
  the session and is logged. Messages of earlier sessions or of other nodes are refused, and
  reordered or dropped messages are detected.
- The transport gives no confidentiality: the proxy and every segment without TLS read commands,
  results and status. Keep TLS up to the proxy (`BROKERIUM_AGENT_TLS=system` verifies its
  certificate) and the plaintext listener on a network you trust. Anyone on the path can still
  block connections, or use up a join token by forwarding its request first.
- Nodes of the insecure transport have no certificate, and their secret neither expires nor
  rotates. Enrolling the node again with a new join token for it replaces the secret; enrolling
  with the other transport revokes the credentials of the old one.

## Clusters that Brokerium creates

Clusters that Brokerium creates on agent hosts or in Docker get the listeners of Apache Kafka
unless they are created with listeners of their own
([Brokerium Enterprise](#listeners-tls-and-sasl-of-created-clusters)). With these defaults they
accept clients without authentication:

- Every listener, for clients, between brokers and of the controllers, is `PLAINTEXT`: traffic
  is neither encrypted nor authenticated.
- Every client therefore connects as `User:ANONYMOUS`, which is a super user
  (`super.users=User:ANONYMOUS`). Clients can do anything, from reading every topic to deleting
  topics, and ACLs do not restrict them: the `StandardAuthorizer` stores and lists the ACLs you
  create, but super users pass every check.

Keep the hosts of such clusters on a network that only trusted clients reach, for example with
firewall rules for ports 9092 and 9093. Clusters you register and nodes you adopt keep the
listeners and the authorization of their own configuration.

## Listeners, TLS and SASL of created clusters

With Brokerium Enterprise (feature `security`), agent and Docker clusters can be created with
listeners, ports, bind addresses, TLS and SASL of your choice
([ADR 0026](../adr/0026-listeners-and-security.md)). The **Listeners and security** section of
**Create on hosts with agents** and **Create in Docker** chooses them, and `bootstrap-cluster`
takes them as `listeners` and `security`
([creating clusters with listeners](clusters.md#listeners-tls-and-sasl-of-new-clusters)). The
Community edition refuses them with 403 `license_required`. Running clusters move to other
listeners and PLAIN users in phases with `change-listeners`
([changing the listeners of a running cluster](#changing-the-listeners-of-a-running-cluster)).

### Listeners

- **Client listeners**: up to eight, each with a name (`[A-Z][A-Z0-9_]*`, not `CONTROLLER`, and
  on Docker clusters not `EXTERNAL`), its own port from 1024, a protocol (`PLAINTEXT`, `SSL`,
  `SASL_PLAINTEXT`, `SASL_SSL`), the mechanisms of SASL listeners (`PLAIN`, `SCRAM-SHA-256`,
  `SCRAM-SHA-512`) and for TLS listeners whether clients present certificates (`clientAuth`:
  `none`, `requested` or `required`, as `ssl.client.auth`).
- **Inter-broker listener**: the client listener that brokers connect to each other on.
- **Controller listener**: `CONTROLLER`, or another name after `change-listeners` moved it, with
  its port and `PLAINTEXT`, SASL with `PLAIN`, or `SSL` with client certificates. SCRAM is refused there: controllers cannot check SCRAM
  credentials when they connect to each other, since these live in the metadata log they have not
  read yet (KAFKA-15513).
- **Bind addresses**: the listeners of a node bind to `0.0.0.0` or, on agent clusters, to one of
  the addresses its agent reports. Nodes advertise their advertised host either way.

The defaults are those of Apache Kafka: `PLAINTEXT` on 9092 for clients and brokers and on 9093
for the controllers. Nodes of Docker clusters also publish the listener Brokerium connects to on
localhost, as `EXTERNAL` from the port base of the cluster and with the security of that
listener, so the ports of the other listeners stay outside the port base to the port base plus
999.

### The Kafka CA and certificates

Brokerium keeps a Kafka CA per installation, apart from the CA of the agents: an ECDSA P-256 key
and a certificate valid for ten years, sealed in the database. For the TLS listeners it issues a
certificate per node, valid for a year, with the advertised host, the host name and the
addresses of the node; Kafka reads certificates and keys as PEM (`ssl.keystore.type=PEM`).
Instead, `security.certificates` takes certificates you upload:

- `ca`: your CA certificate with its key, from which Brokerium issues the certificates of the
  nodes.
- `nodes` (agent clusters only): a certificate with its key per node, and the CA certificates
  that issued them.

The Security tab of the cluster lists its listeners, the CA and the certificate of each node with
its expiry and renewal, and offers the CA certificate for the truststores of clients, also as
`GET /api/v1/clusters/{id}/security/ca.pem`.

### Renewal without restarts

Once an hour Brokerium renews the certificates it issued that expire within 30 days (after two
thirds of shorter lifetimes), whatever the state of the license, writes them to the nodes and
makes Kafka load them without a restart: it sets the keystore location of each TLS listener
again through `IncrementalAlterConfigs` (KAFKA-7429), for brokers through the cluster and for
controllers through the controller listener. **Renew now** in the Security tab, or
`POST /api/v1/clusters/{id}/security/renew`, renews them all at once and reports for each node
whether it got and loaded a new certificate (audited as `cluster.certificates.renew`). Brokerium
does not renew certificates you uploaded for the nodes: upload new ones before they expire, and
the running nodes load them the same way.

### SCRAM and PLAIN users

Brokerium creates SASL users with generated passwords for itself (`brokerium-admin`) and, when
the nodes authenticate to each other with SASL, for the brokers (`brokerium-broker`). The users
listed in `security.users` are created too: their names must not start with `brokerium-`, and
their passwords are uploaded first with `PUT /api/v1/clusters/{id}/security/uploads`, audited as
`cluster.security.uploads` with names, never passwords.

- **SCRAM**: the credentials of these users for each SCRAM mechanism of the listeners are
  written when the storage of the nodes is formatted (`kafka-storage format --add-scram`,
  KIP-900), so the cluster starts with them. Further SCRAM users are managed in the Security tab
  like in any cluster.
- **PLAIN**: Kafka checks PLAIN passwords against the JAAS configuration of the listener, which
  Brokerium renders with these users when the cluster is created. The plan warns about `PLAIN`
  without TLS, since anyone on the network can read the passwords. On a running cluster,
  `security.users` are its PLAIN users: `change-listeners` adds, changes and removes them with a
  rolling restart, after their new passwords were uploaded.

### Authorization

As soon as a client listener authenticates its clients:

- `allow.everyone.if.no.acl.found=false`: clients reach only what ACLs allow them, unless
  `security.allowEveryoneIfNoAcl` keeps it `true`.
- `super.users` lists `User:brokerium-admin`, `User:brokerium-broker` and the certificate
  principals of the nodes and of Brokerium where they authenticate with certificates. These
  principals are `User:` with the distinguished name of the certificate
  (`ssl.principal.mapping.rules`); the certificates Brokerium issues name the cluster, so that the
  nodes of one cluster are no super users of another one with the same CA.
- `User:ANONYMOUS` stays a super user while the nodes connect to each other without
  authentication on the inter-broker or the controller listener, and the plan warns about it:
  whoever reaches such a listener can do anything there.

Without authentication on any client listener, the cluster behaves like the defaults above, and
the plan says so.

### The connection of Brokerium

When the cluster is created, its connection in Brokerium (the `registration` of
`GET /api/v1/clusters/{id}/security`) moves to the listener that Brokerium can authenticate on
best: SASL with TLS, TLS with a client certificate when Brokerium issues the certificates, SASL
without TLS, SCRAM before PLAIN. Brokerium connects as `brokerium-admin`, with its password or a
client certificate issued for it, and trusts the CA of the cluster; listeners without
authentication serve only when no client listener authenticates. When Brokerium can authenticate
on none of the client listeners, for example because they accept only certificates you uploaded,
the plan is refused.

### Changing the listeners of a running cluster

`change-listeners` (Enterprise feature `security`) moves a cluster whose nodes Brokerium runs to
other listeners, ports, protocols, mechanisms, client authentication, bind addresses,
inter-broker and controller listener and PLAIN users. **Change listeners** in the Security tab
edits the listeners of the cluster with the controls of the creation forms and opens the plan;
the API takes the whole target as `listeners` and `security`, like `bootstrap-cluster`. The plan
shows the phases with the nodes each one restarts. Each phase stores the listeners it moves to,
restarts one at a time the nodes whose `server.properties` change, behind health gates, and
marks them applied:

1. **add**: the new listeners next to the old ones. Listeners that keep their name widen here:
   new SASL mechanisms, less strict client authentication, new PLAIN users and passwords.
2. **switch**: the inter-broker listener and the controller listener.
3. **register**: the connection of Brokerium moves to the listener it can authenticate on best
   (see above), and its connection to the controllers to the controller listener.
4. **remove**: the old listeners go, and listeners that keep their name narrow to their new
   mechanisms and client authentication.

Clients outside Brokerium move to the new listeners between the first and the last phase; the
plan names the listeners that the last phase removes. Until then `User:ANONYMOUS` stays a super
user where it was one, so that clients without authentication keep working, and the super users
of the old and the new listeners stay super users. A phase that changes no `server.properties`
restarts nothing, and phases that nothing needs are left out. Cancelling leaves the cluster on
the stored listeners of the last phase, which every node reaches the others on and which every
operation renders; the next `change-listeners` first restarts the nodes that the cancelled phase
did not reach. A listener that changes its port or protocol needs a new name: the old one stays
until the last phase.

- **Certificates** of new TLS listeners come from the Kafka CA, or from your CA or node
  certificates uploaded before the first TLS listener; once the cluster has TLS listeners their
  source stays.
- **SCRAM**: Brokerium creates SCRAM credentials for `brokerium-admin` for every SCRAM mechanism
  of the listeners and for `brokerium-broker` when the brokers log in with SCRAM, before the
  nodes restart with them. SCRAM users of clients are added in the Security tab, before or after
  the change.
- **PLAIN users**: `PUT /api/v1/clusters/{id}/security/uploads` with `users` keeps the new
  passwords of a running cluster aside (`pendingUsers` of `GET /security`) until
  `change-listeners` gives them to the nodes in its first phase; users left out of
  `security.users` are removed. Until every broker has restarted, a user with a new password logs
  in with it on the brokers that restarted and with the old one on the others.
- **Controller listener**: a new port or protocol needs a new name, such as `CONTROLLER_SSL`; the
  controllers listen on both until the last phase. The voters announce the new listener to the
  quorum when they restart (UpdateRaftVoter, KIP-853), and before the nodes switch to it the
  operation waits until every voter has. This needs a dynamic quorum and Kafka 4.1 or later on
  every node: in the lab, voters of Kafka 3.9 and 4.0 did not all announce the new listener, and
  the quorum lost its leader when the nodes switched to it. A static quorum keeps its controller
  listener: migrate it to a dynamic one first (**Migrate quorum**). Docker clusters keep it too
  when the server runs outside the lab network, since it reaches the controllers through the port
  their containers publish.
- **Docker clusters** publish the listener Brokerium connects to as `EXTERNAL`: it takes the
  security of the new listener in the register phase, which restarts the brokers right after
  Brokerium moved its connection.

The audit log records each stored phase as `cluster.listeners`, with the names of listeners and
users, never secrets.

### Secrets

The passwords, the keys of the certificates and the JAAS configurations are sealed in the
database and reach an agent only encrypted for its node
([ADR 0027](../adr/0027-agent-commands-for-0-5.md)), so the insecure agent transport does not
reveal them either. The agent writes them readable for the `kafka` group only, and
`server.properties` with mode `0640`.

## Docker clusters

A server with the Docker socket controls the Docker host, and operators can start containers of
the lab node image there by creating Docker clusters. With the default
`BROKERIUM_DOCKER_PROVIDER=auto` the server offers Docker clusters only in the
[Docker installation](install.md#docker-clusters) and ignores a socket it finds in Kubernetes or
on a host; the Helm chart turns them off. Give the server the socket only for evaluations and
labs ([ADR 0019](../adr/0019-docker-clusters-for-docker-installations.md)).

## Reporting vulnerabilities

See [SECURITY.md](../../SECURITY.md).

## Checks in CI

`govulncheck`, `golangci-lint` (including gosec rules), dependency license checks for Go and
the dashboard, an SPDX SBOM per build and per release.

## Security review

The review before 0.1.0, with its fixes and the accepted risks (for example, viewers can read
message payloads and operators choose which addresses the server connects to):
[security-review-0.1.0.md](../security-review-0.1.0.md).
