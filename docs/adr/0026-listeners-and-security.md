# ADR 0026: Listeners, ports and security of clusters Brokerium runs

- Status: accepted
- Date: 2026-11-20

## Context

Clusters that Brokerium creates listen on PLAINTEXT `0.0.0.0:9092` for clients and brokers and on
PLAINTEXT `0.0.0.0:9093` for the controllers, and `User:ANONYMOUS` is a super user, so ACLs do not
restrict anyone. Ports, bind addresses, TLS and SASL cannot be chosen, and running clusters cannot
be moved to other ports or to authenticated listeners.

## Decision

- **Listener model.** A cluster has named listeners, each with a port, a protocol (`PLAINTEXT`,
  `SSL`, `SASL_PLAINTEXT`, `SASL_SSL`), its SASL mechanisms (`PLAIN`, `SCRAM-SHA-256`,
  `SCRAM-SHA-512`) and for TLS whether clients must present certificates (`ssl.client.auth`). Up
  to eight client listeners, named like `[A-Z][A-Z0-9_]{0,31}`, each on its own port from 1024,
  since Kafka runs as an account that cannot bind lower ports. One of them is the inter-broker
  listener; the controller listener, `CONTROLLER`, is separate, and brokers have it too to reach
  the controllers. Each node of an agent cluster binds to `0.0.0.0` or to one of the `addresses`
  in the host facts of its agent, and advertises its advertised host
  ([ADR 0018](0018-explicit-node-assignment.md)). Defaults are those of Apache Kafka: clients and
  brokers on 9092, controllers on 9093, PLAINTEXT, which keeps existing clusters as they are.
  Docker clusters call their client listener `INTERNAL` and also publish the listener Brokerium
  connects to on localhost as `EXTERNAL`, from `portBase` and with the security of that listener,
  so the other listeners keep their ports outside that range.
- **Controller listener.** PLAINTEXT, SASL with PLAIN, or TLS with required client certificates.
  SCRAM is refused there: controllers cannot authenticate each other with SCRAM while the
  credentials live in the metadata log they have not loaded yet (KAFKA-15513).
- **TLS.** Brokerium keeps a Kafka CA per installation, apart from the agent CA: an ECDSA P-256
  key and a certificate for ten years, sealed in the database. It issues a certificate per node
  for a year with the advertised host, the host name and the addresses of the node, as
  `CN=kafka-node,OU=<cluster>,O=Brokerium`, and one for itself (`CN=brokerium-admin`) when its
  listener or a TLS controller listener asks for a client certificate. Certificates and keys are
  PEM files (`ssl.keystore.type=PEM`, PKCS #8 keys without a password), and
  `ssl.principal.mapping.rules` turns a certificate into `User:` and its distinguished name, so
  the nodes of one cluster are no super users of another cluster with the same CA. Once an hour,
  whatever the license, Brokerium renews the certificates it issued 30 days before expiry (after
  two thirds of shorter lifetimes) and makes Kafka load them without a restart by setting the
  same keystore location again through IncrementalAlterConfigs (KAFKA-7429): brokers through the
  cluster, controllers through the controller listener. Operators can instead upload their own CA
  certificate and key, from which Brokerium issues, or on agent clusters a certificate and key per
  node, which Brokerium does not renew but makes running nodes load the same way. The dashboard
  and `GET /clusters/{id}/security/ca.pem` offer the CA certificate for clients.
- **SASL.** SCRAM credentials for the admin of Brokerium (`brokerium-admin`), for the brokers
  (`brokerium-broker`, when the nodes authenticate to each other with SASL) and for the users the
  operator lists are created for every SCRAM mechanism of the listeners when the storage is
  formatted (`kafka-storage format --add-scram`, KIP-900); later SCRAM users through the Security
  tab. The passwords of listed users are uploaded before the cluster is created; their names do
  not start with `brokerium-`. PLAIN users are kept by Brokerium, sealed, and rendered into the
  JAAS configuration of each listener and mechanism; the nodes log in on the inter-broker listener
  with its mechanism and on the controller listener with PLAIN. PLAIN users are chosen when the
  cluster is created; changing them on a running cluster restarts the nodes one by one and comes
  with `change-listeners`.
- **Authorization.** With authentication on a client listener, `allow.everyone.if.no.acl.found`
  is `false` unless the operator keeps it on (`allowEveryoneIfNoAcl`), and `super.users` lists the
  admin of Brokerium, the principal of the brokers and the certificate principals of Brokerium and
  of the nodes where they authenticate with certificates. `User:ANONYMOUS` stays a super user
  while the nodes connect to each other without authentication on the inter-broker or the
  controller listener. Without authentication the current behaviour stays, and the problems
  report it. The plan warns about both and about PLAIN without TLS.
- **Secrets.** Passwords, keys and JAAS settings are sealed in the database and reach the agent
  only encrypted for that node (ADR 0027), so the insecure agent transport
  ([ADR 0017](0017-agent-transport-behind-proxies.md)) does not reveal them. The agent writes them
  readable for the `kafka` group only; `server.properties` becomes `0640`.
- **Registration.** After a creation or a change, the connection profile of the cluster in
  Brokerium moves to the listener it can authenticate on best, with the admin credentials and the
  CA: SASL with TLS, TLS with a client certificate when Brokerium issues the certificates, SASL
  without TLS, SCRAM before PLAIN, and a listener without authentication only when no client
  listener authenticates. A plan in which Brokerium can authenticate on no client listener is
  refused.
- **Running clusters.** `change-listeners` moves a managed cluster in phases, each a rolling
  restart with health gates: add the new listeners; switch the inter-broker and controller
  listeners; switch the registration of Brokerium; remove the old listeners. Changing the
  controller listener of a dynamic quorum also updates the voter endpoints (UpdateRaftVoter,
  KIP-853), verified in the lab before it is offered. Clients outside Brokerium have to move to
  the new listeners between the phases; the plan says so.
- **Edition.** Listeners, ports, bind addresses, TLS, SASL, `change-listeners` and the security
  API of a cluster (its listeners, connection and certificates, uploads of passwords, a CA or
  certificates of nodes, the CA certificate and renewal on demand) are the Enterprise feature
  `security`. Clusters keep their listeners and their certificates are renewed without a license.

## Consequences

- Clusters can be created with authentication and encryption from the start and moved to them
  later without downtime.
- The Kafka CA is a secret of the installation; losing the database means issuing new
  certificates.
- Plain-text clusters keep working unchanged.
