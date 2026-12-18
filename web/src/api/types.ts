// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0
//
// JSON contract of the Brokerium REST API (/api/v1). Mirrors the Go types in internal/.

export type Role = 'admin' | 'operator' | 'viewer';

export interface User {
  id: string;
  username: string;
  role: Role;
  disabled: boolean;
  createdAt: string;
  updatedAt: string;
}

export type SecurityProtocol = 'PLAINTEXT' | 'SSL' | 'SASL_PLAINTEXT' | 'SASL_SSL';
export type SaslMechanism = 'PLAIN' | 'SCRAM-SHA-256' | 'SCRAM-SHA-512' | 'AWS_MSK_IAM' | 'OAUTHBEARER';

export interface Security {
  protocol: SecurityProtocol;
  saslMechanism?: SaslMechanism | '';
  username?: string;
  tlsServerName?: string;
  tlsInsecureSkipVerify?: boolean;
  tlsCaCertPem?: string;
  awsRegion?: string;
}

/** Write-only: never returned by the API. */
export interface Secrets {
  password?: string;
  tlsClientCertPem?: string;
  tlsClientKeyPem?: string;
  awsAccessKeyId?: string;
  awsSecretAccessKey?: string;
  awsSessionToken?: string;
  oauthToken?: string;
  kubeconfig?: string;
}

export type Provider = 'external' | 'agent' | 'docker' | 'strimzi';
export type Flavor = 'apache' | 'msk' | 'confluent-cloud' | 'aiven';

export interface Cluster {
  id: string;
  name: string;
  provider: Provider;
  flavor: Flavor;
  bootstrapServers: string[];
  security: Security;
  labels: Record<string, string>;
  settings: Record<string, unknown>;
  kafkaClusterId: string;
  createdAt: string;
  updatedAt: string;
}

/** Body of POST /clusters, POST /clusters/test and PATCH /clusters/{id}. */
export interface ClusterRequest {
  name?: string;
  provider?: Provider;
  flavor?: Flavor;
  bootstrapServers?: string[];
  security?: Security;
  secrets?: Secrets;
  labels?: Record<string, string>;
  settings?: Record<string, unknown>;
  skipTest?: boolean;
}

export interface TestResult {
  ok: boolean;
  clusterId?: string;
  brokers: number;
  error?: string;
}

export type Severity = 'critical' | 'warning' | 'info';

export interface Issue {
  severity: Severity;
  code: string;
  message: string;
}

export type HealthStatus = 'ok' | 'warning' | 'critical' | 'unreachable' | 'unknown';

/**
 * kraft: every broker runs KRaft; zookeeper: every broker runs ZooKeeper; migration: otherwise,
 * or a broker has zookeeper.metadata.migration.enable. Empty while no broker could be told.
 */
export type KafkaMode = 'kraft' | 'zookeeper' | 'migration' | '';

export interface Health {
  status: HealthStatus;
  issues: Issue[];
  brokers: number;
  brokersAlive: number;
  brokersFenced: number;
  brokersCordoned: number;
  topics: number;
  partitions: number;
  offlinePartitions: number;
  underReplicated: number;
  underMinIsr: number;
  atMinIsr: number;
  reassigning: number;
  quorumLeader: number;
  voters: number;
  votersLagging: number;
  diskUsedPercentMax: number;
  /** Empty on ZooKeeper-based clusters. */
  metadataVersion: string;
  kraftVersion: number;
  mode: KafkaMode;
  /** Quorum leader, or the controller broker of a ZooKeeper-based cluster; -1 when none or unknown. */
  controller: number;
  /** Distinct Kafka versions of the brokers, oldest first. */
  versions: string[] | null;
  mixedVersions: boolean;
}

export interface Capabilities {
  manageTopics: boolean;
  manageConfigs: boolean;
  manageAcls: boolean;
  manageScram: boolean;
  manageQuotas: boolean;
  manageGroups: boolean;
  browseMessages: boolean;
  reassign: boolean;
  electLeaders: boolean;
  cordon: boolean;
  unregisterBrokers: boolean;
  describeQuorum: boolean;
  removeVoters: boolean;
  addControllers: boolean;
  provisionNodes: boolean;
  restartNodes: boolean;
  upgradeVersion: boolean;
  finalizeFeatures: boolean;
  migrateQuorum: boolean;
  scaleNodePools: boolean;
  notes: string[];
}

export interface ClusterSummary {
  cluster: Cluster;
  health: Health;
  capabilities: Capabilities;
  error?: string;
  updatedAt: string;
}

export interface Endpoint {
  name: string;
  host: string;
  port: number;
}

export interface QuorumReplica {
  nodeId: number;
  directoryId: string;
  role: 'leader' | 'follower' | 'observer';
  logEndOffset: number;
  lag: number;
  lastFetchTimestamp: number;
  lastCaughtUpTimestamp: number;
  endpoints?: Endpoint[];
}

export interface Quorum {
  leaderId: number;
  leaderEpoch: number;
  highWatermark: number;
  voters: QuorumReplica[];
  observers: QuorumReplica[];
}

export interface LogDir {
  path: string;
  totalBytes: number;
  usableBytes: number;
  dataBytes: number;
  cordoned: boolean;
  error?: string;
}

export interface Broker {
  id: number;
  host: string;
  port: number;
  rack: string;
  fenced: boolean;
  alive: boolean;
  cordoned: boolean;
  logDirs: LogDir[] | null;
  diskTotalBytes: number;
  diskUsableBytes: number;
  dataBytes: number;
  replicas: number;
  leaders: number;
  preferredLeaders: number;
  /**
   * Exact release from the agent ("4.3.1"), else estimated from ApiVersions ("3.5", "3.4 to 3.5",
   * "4.4 or later"); empty when unknown.
   */
  version: string;
  versionExact: boolean;
  mode: KafkaMode;
  processRoles?: string;
  zookeeperConnect?: string;
  interBrokerProtocolVersion?: string;
}

export interface Partition {
  id: number;
  leader: number;
  leaderEpoch: number;
  replicas: number[];
  isr: number[];
  offline?: number[] | null;
  sizeBytes: number;
  /** Replica size per broker id. */
  replicaBytes?: Record<string, number> | null;
  error?: string;
}

export interface Topic {
  name: string;
  id: string;
  internal: boolean;
  replicationFactor: number;
  minInsyncReplicas: number;
  configs: Record<string, string>;
  sizeBytes: number;
  partitions: Partition[];
  error?: string;
}

export interface Reassignment {
  topic: string;
  partition: number;
  replicas: number[];
  adding: number[] | null;
  removing: number[] | null;
}

/** Consumer groups (classic and KIP-848) or share groups (KIP-932). */
export type GroupType = 'consumer' | 'share';

export interface Group {
  id: string;
  type: GroupType;
  state: string;
  protocolType: string;
  members: number;
  lag: number;
  topics: string[] | null;
  error?: string;
}

export interface Feature {
  name: string;
  finalized: number;
  supportedMin: number;
  supportedMax: number;
}

export interface Snapshot {
  collectedAt: string;
  durationMs: number;
  clusterId: string;
  mode: KafkaMode;
  mixedVersions: boolean;
  /** Controller named by Metadata: meaningful on ZooKeeper-based clusters only. */
  controllerId: number;
  brokers: Broker[];
  quorum?: Quorum;
  features: Feature[];
  topics: Topic[];
  reassignments: Reassignment[];
  groups: Group[];
  errors?: string[];
}

/** GET /clusters/{id} */
export interface ClusterView {
  cluster: Cluster;
  snapshot?: Snapshot;
  health: Health;
  capabilities: Capabilities;
  error?: string;
  updatedAt: string;
}

export interface ConfigEntry {
  name: string;
  value: string;
  source: string;
  sensitive: boolean;
}

/** GET /clusters/{id}/topics/{topic} */
export interface TopicDetail {
  topic: Topic;
  configs: ConfigEntry[];
  offsets: Record<string, { start?: number; end?: number }>;
}

export interface GroupPartitionLag {
  topic: string;
  partition: number;
  committed: number;
  end: number;
  lag: number;
  member: string;
  clientId: string;
  host: string;
}

/** GET /clusters/{id}/groups/{group} */
export interface GroupDetail {
  group: string;
  type: GroupType;
  state: string;
  protocolType: string;
  members: number;
  totalLag: number;
  partitions: GroupPartitionLag[];
  error: string;
}

export interface RateEntry {
  bytesInPerSec: number;
  messagesInPerSec: number;
}

/** GET /clusters/{id}/rates — agentless estimates (ADR 0010). */
export interface Rates {
  sampledAt: string;
  windowSeconds: number;
  brokers: Record<string, RateEntry>;
  topics: Record<string, RateEntry>;
}

// ---------------------------------------------------------------- operations

export type OperationStatus = 'planned' | 'pending' | 'running' | 'paused' | 'succeeded' | 'failed' | 'cancelled';
export type StepStatus = 'pending' | 'running' | 'succeeded' | 'failed' | 'skipped';

export interface Step {
  index: number;
  name: string;
  kind: string;
  args: unknown;
  alwaysRun: boolean;
  status: StepStatus;
  detail: unknown;
  error: string;
  startedAt: string | null;
  finishedAt: string | null;
}

export interface PartitionMove {
  topic: string;
  partition: number;
  from: number[];
  to: number[];
  sizeBytes: number;
  replicaMoves: number;
  leaderChange: boolean;
}

export interface BrokerLoad {
  id: number;
  rack: string;
  replicas: number;
  leaders: number;
  dataBytes: number;
  bytesInPerSec: number;
  excluded: boolean;
}

export interface DistributionStats {
  brokers: BrokerLoad[];
  replicaSpread: number;
  leaderSpread: number;
  dataSpreadBytes: number;
  score: number;
}

export interface OperationPlan {
  summary: string;
  warnings: string[];
  irreversible: boolean;
  moves?: PartitionMove[];
  before?: DistributionStats;
  after?: DistributionStats;
  dataToMoveBytes?: number;
  details?: Record<string, unknown>;
}

export interface Operation {
  id: string;
  clusterId: string;
  type: string;
  status: OperationStatus;
  summary: string;
  params: Record<string, unknown>;
  plan: OperationPlan;
  irreversible: boolean;
  currentStep: number;
  requestedAction: string;
  error: string;
  createdBy: string;
  createdAt: string;
  startedAt: string | null;
  finishedAt: string | null;
  updatedAt: string;
  steps?: Step[];
}

/** GET /operation-types */
export interface OperationType {
  type: string;
  title: string;
  description: string;
  scope: 'cluster' | 'broker' | 'controller' | 'node';
  /** Capabilities that must all be true for the action to be offered. */
  requires: (keyof Capabilities)[];
  irreversible: boolean;
  /** Enterprise feature the license must cover; missing for Community operations. */
  feature?: string;
}

/** Agent host (AgentNode.id) chosen for a new broker or controller. */
export interface HostChoice {
  node: string;
  rack?: string;
  nodeId?: number;
}

/** Kafka role of a node: combined nodes run broker and controller in one process. */
export type NodeRole = 'controller' | 'broker' | 'combined';

export interface BootstrapNode {
  node: string;
  role: NodeRole;
  nodeId?: number;
  rack?: string;
}

/** The Kafka configuration that a new cluster starts with; empty values keep the defaults. */
export interface StartConfiguration {
  /** Values of broker keys for the whole cluster. */
  cluster?: Record<string, string>;
  /** Values of dynamic keys for single brokers, by node id. */
  brokers?: Record<string, Record<string, string>>;
  /** Heap options such as "-Xms1g -Xmx1g". */
  brokerHeap?: string;
  controllerHeap?: string;
}

/** Security protocols of the listeners of the clusters Brokerium creates (ADR 0026). */
export type ListenerProtocol = 'PLAINTEXT' | 'SSL' | 'SASL_PLAINTEXT' | 'SASL_SSL';

export type ListenerMechanism = 'PLAIN' | 'SCRAM-SHA-256' | 'SCRAM-SHA-512';

/** Whether clients of a TLS listener present certificates, as ssl.client.auth. */
export type ListenerClientAuth = 'none' | 'requested' | 'required';

/** A listener of the nodes of a cluster that Brokerium runs. */
export interface Listener {
  name: string;
  port: number;
  protocol: ListenerProtocol;
  /** SASL_PLAINTEXT and SASL_SSL listeners only. */
  mechanisms?: ListenerMechanism[];
  /** TLS listeners only; none by default. */
  clientAuth?: ListenerClientAuth;
}

/** The listeners of the nodes of a cluster that Brokerium runs. */
export interface Listeners {
  /** Listeners of brokers and combined nodes. */
  clients: Listener[];
  /** The client listener that brokers connect to each other on. */
  interBroker: string;
  /** The listener of controllers and combined nodes, CONTROLLER unless the cluster moved to another one. */
  controller: Listener;
  /** Agent clusters: the address the listeners of a node bind to instead of 0.0.0.0, by agent node id. */
  bind?: Record<string, string>;
  /** Set while change-listeners moves the cluster to other listeners. */
  transition?: ListenerTransition;
}

/** The phases of change-listeners. */
export type ListenerPhase = 'resume' | 'add' | 'switch' | 'register' | 'remove';

/** Listeners between two phases of change-listeners, the old and the new next to each other. */
export interface ListenerTransition {
  /** The last phase the listeners come from. */
  phase: ListenerPhase;
  /** Not every node has restarted with these listeners yet. */
  partial?: boolean;
  /** Client listeners that the cluster keeps until their clients have moved. */
  leaving?: string[];
  /** A second controller listener: the new one until the nodes switch to it, the old one after that. */
  controller?: Listener;
  /** The client listener Brokerium connects to while the listeners change. */
  registration?: string;
  superUsers?: string[];
}

/** brokerium: the Kafka CA of the installation; ca: an uploaded CA with its key; nodes: an uploaded certificate per node. */
export type CertificateSource = 'brokerium' | 'ca' | 'nodes';

/** Certificates, authorization and SASL users of the listeners of a cluster that Brokerium runs. */
export interface ListenerSecurity {
  certificates?: CertificateSource;
  /** Keeps allow.everyone.if.no.acl.found=true although a client listener authenticates. */
  allowEveryoneIfNoAcl?: boolean;
  /** SASL users the cluster starts with besides those of Brokerium; their passwords are uploaded first. */
  users?: string[];
}

/**
 * Params per operation type (body of POST /clusters/{id}/operations: {type, params}).
 * The server always returns a 'planned' operation; POST /operations/{id}/confirm starts it.
 */
export interface OperationParams {
  rebalance: {
    mode?: 'even' | 'replicas' | 'leaders';
    excludeBrokers?: number[];
    topics?: string[];
    maxMoves?: number;
    throttleBytesPerSec?: number;
    batchSize?: number;
    rackAware?: boolean;
  };
  'move-partitions': {
    moves: { topic: string; partition: number; replicas: number[] }[];
    throttleBytesPerSec?: number;
    batchSize?: number;
  };
  'elect-leaders': { topics?: string[] };
  'cordon-broker': { brokerId: number; cordon: boolean };
  'drain-broker': { brokerId: number; decommission?: boolean; throttleBytesPerSec?: number };
  'unregister-broker': { brokerId: number };
  /** Agent clusters take the hosts in nodes; Docker clusters a count. */
  'add-broker': { count?: number; rack?: string; rebalance?: boolean; nodes?: HostChoice[] };
  /** node: the agent host of an agent cluster; same-id defaults to the host the broker has. */
  'replace-broker': { brokerId: number; mode?: 'new-id' | 'same-id'; node?: string };
  /** node: the agent host of an agent cluster. */
  'add-controller': { node?: string; nodeId?: number };
  'remove-controller': { nodeId: number };
  'migrate-quorum': Record<string, never>;
  'rolling-restart': { nodeIds?: number[] };
  'rolling-upgrade': { version: string };
  'finalize-upgrade': Record<string, never>;
  /** Agent clusters take their hosts in nodes; Docker clusters counts, racks and a port base. */
  'bootstrap-cluster': {
    controllers?: number;
    brokers?: number;
    combined?: number;
    version?: string;
    racks?: string[];
    quorum?: 'dynamic' | 'static';
    portBase?: number;
    nodes?: BootstrapNode[];
    /** Brokerium Enterprise: the Kafka configuration that the nodes start with. */
    configuration?: StartConfiguration;
    /** Brokerium Enterprise: the id that the storage of every node is formatted with. */
    kafkaClusterId?: string;
    /** Brokerium Enterprise: the listeners of the nodes instead of those of Apache Kafka. */
    listeners?: Listeners;
    /** Brokerium Enterprise: certificates, authorization and SASL users of the listeners. */
    security?: ListenerSecurity;
  };
  'destroy-cluster': Record<string, never>;
  'scale-node-pool': { pool: string; replicas: number };
}

// ---------------------------------------------------------------- data plane

export type ByteEncoding = 'utf8' | 'base64';

export interface MessageHeader {
  key: string;
  value: string;
  /** Omitted for text. */
  encoding?: ByteEncoding;
}

export interface Message {
  partition: number;
  offset: number;
  timestamp: string;
  key: string | null;
  value: string | null;
  headers: MessageHeader[];
  keyEncoding: ByteEncoding;
  valueEncoding: ByteEncoding;
}

export interface Acl {
  resourceType: 'TOPIC' | 'GROUP' | 'CLUSTER' | 'TRANSACTIONAL_ID' | 'DELEGATION_TOKEN' | 'USER';
  resourceName: string;
  patternType: 'LITERAL' | 'PREFIXED';
  principal: string;
  host: string;
  operation: string;
  permission: 'ALLOW' | 'DENY';
}

export interface ScramUser {
  user: string;
  mechanisms: { mechanism: 'SCRAM-SHA-256' | 'SCRAM-SHA-512'; iterations: number }[];
}

export interface QuotaEntity {
  type: 'user' | 'client-id' | 'ip';
  /** null means the default entity. */
  name: string | null;
}

export interface QuotaEntry {
  entity: QuotaEntity[];
  values: Record<string, number>;
}

// ---------------------------------------------------------------- nodes and agents

/** A Kafka broker or controller JVM on an agent host. */
export interface KafkaProcess {
  pid: number;
  /** Epoch milliseconds; 0 when unknown. */
  startTimeMs: number;
  /** From the kafka-clients jar on the classpath; empty when unknown. */
  version: string;
  /** The classpath holds jars of several Kafka versions. */
  mixedVersions: boolean;
  user: string;
}

export interface NodeStatus {
  running?: boolean;
  activeVersion?: string;
  installedVersions?: string[];
  meta?: { clusterId: string; nodeId: number; directoryId: string; formatted: boolean };
  dataBytes?: number;
  diskFreeBytes?: number;
  hostname?: string;
  pid?: number;
  lastExit?: string;
  processRoles?: string;
  javaVersion?: string;
  adopted?: boolean;
  /** The first Kafka data directory. */
  kafkaDataDir?: string;
  /** The Kafka process the agent runs (pid 0 when none); agents before 0.3.2 do not report it. */
  kafkaProcess?: KafkaProcess;
  /** Kafka processes on the host that the agent does not run. */
  foreignKafka?: KafkaProcess[];
  /** Directories of the node, rendered as log.dirs, metadata.log.dir and LOG_DIR; agents from 0.5.0. */
  paths?: NodePaths;
  /** Disk use of every data directory and of the metadata directory; agents from 0.5.0. */
  directories?: DirectoryUsage[];
  artifacts?: InstalledArtifact[];
  /** Limits of the Kafka log files; absent when Kafka keeps the logging configuration of its release. */
  logging?: KafkaLogging;
}

export interface NodePaths {
  dataDirs: string[];
  /** Empty when the metadata log lives in the first data directory. */
  metadataDir: string;
  logDir: string;
  kafkaDir: string;
  managedDir: string;
  artifactsDir: string;
}

/**
 * Kafka directories that the install command of a host sets (BROKERIUM_AGENT_KAFKA_DATA_DIRS,
 * _METADATA_DIR, _LOG_DIR and _DIR); those left out keep an earlier install or the defaults.
 */
export interface HostPaths {
  dataDirs?: string[];
  metadataDir?: string;
  logDir?: string;
  kafkaDir?: string;
}

export interface DirectoryUsage {
  path: string;
  usedBytes: number;
  freeBytes: number;
  totalBytes: number;
}

export interface InstalledArtifact {
  kind: string;
  version: string;
  path: string;
  sha256: string;
}

export interface KafkaLogging {
  maxAgeDays: number;
  maxFiles: number;
}

/** What agents from 0.5.0 announce when they connect. */
export type AgentCapability =
  | 'sealed-files'
  | 'artifacts'
  | 'autostart'
  | 'host-facts'
  | 'paths'
  | 'logging'
  | 'sealed-config';

/** Host facts of an agent from 0.5.0; numbers it cannot read are -1. */
export interface HostFacts {
  collectedMs: number;
  os: string;
  kernel: string;
  memoryBytes: number;
  swapBytes: number;
  transparentHugepages: string;
  netCoreRmemMax: number;
  netCoreWmemMax: number;
  vmMaxMapCount: number;
  vmSwappiness: number;
  /** Soft limits of the Kafka process: -1 for unlimited, 0 when no Kafka process runs. */
  kafkaOpenFilesLimit: number;
  kafkaProcessesLimit: number;
  /** systemctl is-enabled of brokerium-kafka.service; empty when Kafka is not a systemd unit. */
  kafkaUnitEnabled: string;
  kafkaJars: string[];
  logDirBytes: number;
  logDirFiles: number;
  /** Addresses the listeners of Kafka can bind to besides 0.0.0.0; missing before 0.5.0. */
  addresses?: string[];
}

export interface AgentNode {
  id: string;
  name: string;
  clusterId: string | null;
  role: '' | NodeRole;
  kafkaNodeId: number | null;
  hostname: string;
  /** Host that the listeners of the node advertise; defaults to the reported host name. */
  advertisedHost: string;
  /** Default broker.rack when the node joins a cluster; empty for none. */
  rack: string;
  agentVersion: string;
  /** Empty for agents before 0.5.0. */
  capabilities: AgentCapability[];
  /** X25519 key (base64) that secrets for the node are sealed for; null for agents before 0.5.0. */
  sealPublicKey: string | null;
  hostFacts: HostFacts | null;
  /** insecure: signed messages behind a TLS-terminating proxy instead of a client certificate. */
  transport: 'mtls' | 'insecure';
  status: NodeStatus;
  labels: Record<string, string> | null;
  providerRef: string;
  lastSeenAt: string | null;
  createdAt: string;
  connected: boolean;
  /** Expiry of the current agent certificate; unknown until the agent connects. */
  certNotAfter: string | null;
  certificateState: CertificateState;
}

/** expiring: close to its expiry and not renewed; empty when the expiry is unknown. */
export type CertificateState = '' | 'ok' | 'expiring' | 'expired';

/** POST /join-tokens */
export interface JoinTokenResponse {
  token: string;
  expiresAt: string;
  command: string;
}

// ---------------------------------------------------------------- Kafka releases and upgrades

/** Where the list of Kafka releases comes from: the mirror, the Apache archive or the built-in list. */
export type ReleaseSourceName = 'mirror' | 'archive' | 'builtin';

/** GET /kafka-releases: releases from the oldest supported line on, oldest first. */
export interface KafkaReleases {
  versions: string[];
  source: ReleaseSourceName;
  url?: string;
  fetchedAt?: string;
  /** Why the mirror or the archive did not answer. */
  error?: string;
}

export type ReleaseSource = Omit<KafkaReleases, 'versions'>;

/** A known defect of Kafka releases, with the releases of the cluster or the target that have it. */
export interface KafkaDefect {
  id: string;
  url: string;
  summary: string;
  versions: string[];
  /** Releases in the release list that fix it. */
  fixedIn: string[];
  /** Only starting on or upgrading to an affected release meets it. */
  targetOnly: boolean;
  /** The broker setting that exposes a cluster, when the broker configurations were not read. */
  setting?: string;
}

/** The Kafka release of one node and the Java runtime of its host. */
export interface NodeRelease {
  name: string;
  role: NodeRole;
  nodeId: number;
  /** As the agent reports it, else estimated from the protocol versions such as "4.3"; empty when unknown. */
  version: string;
  exact: boolean;
  /** An agent of the cluster runs the node, so upgrades restart it. */
  managed: boolean;
  javaVersion?: string;
}

/** A release the cluster could be upgraded to. */
export interface UpgradeTarget {
  version: string;
  /** The latest release of its line in the release list. */
  latest: boolean;
  allowed: boolean;
  /** Why the cluster cannot be upgraded to it and what to do first. */
  problems: string[];
  warnings: string[];
  defects: KafkaDefect[];
  minJava: number;
  /** The Java feature releases the documentation of its line supports. */
  java: number[];
}

/** GET /clusters/{id}/upgrade-targets */
export interface UpgradeReport {
  mode: KafkaMode;
  current: {
    /** The release every node runs; empty when they run different ones or one is not known exactly. */
    version: string;
    versions: string[];
    nodes: NodeRelease[];
    /** Known defects of these releases that the restarts of an upgrade meet. */
    defects: KafkaDefect[];
    notes: string[];
  };
  releases: ReleaseSource;
  targets: UpgradeTarget[];
}

export interface AuditEntry {
  id: number;
  at: string;
  actor: string;
  action: string;
  clusterId: string;
  target: string;
  result: string;
  detail: unknown;
}

// ---------------------------------------------------------------- editions and licenses

export type Edition = 'community' | 'enterprise';

/** none: no license key. Enterprise features work in valid and grace. */
export type LicenseState = 'none' | 'invalid' | 'valid' | 'grace' | 'expired';

/** environment: BROKERIUM_LICENSE; file: BROKERIUM_LICENSE_FILE; database: added through the API. */
export type LicenseSource = 'environment' | 'file' | 'database';

/** A feature of Brokerium Enterprise. */
export interface EditionFeature {
  id: string;
  title: string;
  description: string;
  /** The license covers the feature and is valid or in its grace period. */
  licensed: boolean;
}

/** The license key in use. For a key that does not verify only state, source and error are set. */
export interface LicenseInfo {
  id: string;
  customer: string;
  email: string;
  /** Feature ids, or '*' for all features. */
  features: string[];
  issuedAt?: string;
  notBefore?: string;
  expiresAt?: string;
  graceEndsAt?: string;
  state: Exclude<LicenseState, 'none'>;
  source: LicenseSource;
  error?: string;
}

/** GET /license */
export interface LicenseView {
  edition: Edition;
  features: EditionFeature[];
  license: LicenseInfo | null;
}

// ---------------------------------------------------------------- server

/** Whether the server can create clusters of a provider; reason says why not. */
export interface ProviderAvailability {
  available: boolean;
  reason: string;
}

/** GET /server */
export interface ServerInfo {
  version: string;
  commit: string;
  date: string;
  edition: Edition;
  providers: { docker: ProviderAvailability };
  /** Kafka release of new clusters when the plan names none. */
  defaultKafkaVersion: string;
}

/** A license or notice file of the server, named as in /licenses of the container images. */
export interface LegalFile {
  name: string;
  title: string;
  text: string;
}

/** GET /notices: LICENSE, LICENSE-enterprise in Enterprise builds, NOTICE and THIRD_PARTY_NOTICES. */
export interface Notices {
  files: LegalFile[];
}

export interface ApiErrorBody {
  error: { code: string; message: string };
}
