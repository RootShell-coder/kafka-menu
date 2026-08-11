import type {
  AuditEventRow,
  ACLRow,
  AccessGroupRow,
  AccessRoleRow,
  BootstrapResponse,
  CapabilityRow,
  ConsumerGroupRow,
  ClusterFeatureRow,
  KafkaAPIVersionRow,
  BrokerStorageReplicaRow,
  BrokerConfigRow,
  ClusterRow,
  ClusterMemberRow,
  CertificateMaterialRow,
  KerberosMaterialRow,
  EffectiveAccessResponse,
  GroupAssignmentRow,
  IdentityPrincipalRow,
  GroupOffsetRow,
  KSQLDetailRow,
  KSQLInfoRow,
  KSQLObjectRow,
  KSQLQueryResult,
  PlatformEndpointRow,
  KafkaConnectorRow,
  KafkaConnectPluginRow,
  KafkaConnectWorkerResponse,
  Metric,
  MessageRow,
  MessageDisplayMode,
  QuotaRow,
  ReassignmentRow,
  ClusterFeatureLevelRow,
  DurableOperationRow,
  RootSessionResponse,
  OIDCSessionResponse,
  SCRAMRow,
  SchemaRow,
  SchemaSubjectRow,
  SettingsGroup,
  TopicDetailRow,
} from "../api/types";
import type { AuditWatcher, MetadataWatcher, OperationWatcher } from "../api/watch";
import type { ClusterConnectionStatus } from "./cluster-connection";

export type WatchState = "idle" | "connecting" | "live" | "stale" | "error";
export type ScreenKey =
  | "overview"
  | "brokers"
  | "topics"
  | "consumer-groups"
  | "messages"
  | "audit"
  | "schema-registry"
  | "ksql"
  | "kafka-connect"
  | "acls"
  | "quotas"
  | "scram"
  | "reassignments"
  | "features"
  | "operations"
  | "clusters"

  | "certificates"
  | "users"
  | "groups"
  | "roles"
  | "settings";
export type ResourceState = "idle" | "loading" | "ready" | "error";
export type TopicWorkspaceView = "directory" | "overview" | "partitions" | "configuration" | "messages" | "consumer-groups";

export interface ResourceWatchState<TConnection> {
  state: WatchState;
  lastUpdate: Date | null;
  errorMessage: string;
  connection: TConnection | null;
}

export interface AppState {
  data: BootstrapResponse | null;
  activeScreen: ScreenKey;
  clusters: ClusterRow[];
  supportedKafkaVersions: string[];
  selectedClusterID: string | null;
  clusterTestMetrics: Metric[];
  clustersState: ResourceState;
  clusterTestState: ResourceState;
  clustersError: string;
  clusterTestError: string;
  clusterConnections: Record<string, ClusterConnectionStatus>;
  clusterMembers: ClusterMemberRow[];
  clusterMembersState: ResourceState;
  clusterMembersError: string;
  clusterMembersAbort: AbortController | null;
  clustersAbort: AbortController | null;
  certificateMaterials: CertificateMaterialRow[];
  selectedCertificateID: string | null;
  certificatesState: ResourceState;
  certificatesError: string;
  certificatesAbort: AbortController | null;
  connectionMaterialMode: "tls" | "kerberos";
  kerberosMaterials: KerberosMaterialRow[];
  selectedKerberosMaterialID: string | null;
  kerberosMaterialsState: ResourceState;
  kerberosMaterialsError: string;
  kerberosMaterialsAbort: AbortController | null;
  clusterTestAbort: AbortController | null;
  settingsSections: SettingsGroup[];
  selectedSettingKey: string | null;
  settingsState: ResourceState;
  settingsError: string;
  settingsAbort: AbortController | null;
  rootSession: RootSessionResponse | null;
  rootSessionState: ResourceState;
  rootSessionError: string;
  oidcSession: OIDCSessionResponse | null;
  oidcSessionState: ResourceState;
  oidcSessionError: string;
  accessGroups: AccessGroupRow[];
  accessRoles: AccessRoleRow[];
  accessCapabilities: CapabilityRow[];
  groupAssignments: GroupAssignmentRow[];
  identityPrincipals: IdentityPrincipalRow[];
  usersView: "users" | "profiles" | "roles";
  userAccessFilter: "all" | "assigned" | "unassigned";
  userRoleSetFilter: string;
  userClusterFilter: string;
  selectedIdentityPrincipalKey: string | null;
  expandedIdentityPrincipalKey: string | null;
  effectiveAccess: EffectiveAccessResponse | null;
  selectedPreviewPrincipalKey: string | null;
  previewEffectiveAccess: EffectiveAccessResponse | null;
  previewEffectiveAccessState: ResourceState;
  previewEffectiveAccessError: string;
  previewEffectiveAccessAbort: AbortController | null;
  selectedAccessGroupID: string | null;
  selectedAccessRoleID: string | null;
  groupsState: ResourceState;
  groupsError: string;
  groupsAbort: AbortController | null;
  selectedTopic: string | null;
  topicWorkspaceView: TopicWorkspaceView;
  selectedTopicDetail: TopicDetailRow | null;
  topicDetailState: ResourceState;
  topicDetailError: string;
  topicDetailAbort: AbortController | null;
  topicConsumerGroups: ConsumerGroupRow[];
  topicConsumerGroupsState: ResourceState;
  topicConsumerGroupsError: string;
  topicConsumerGroupsAbort: AbortController | null;
  selectedBroker: number | null;
  clusterFeatures: ClusterFeatureRow[];
  brokerAPIVersions: KafkaAPIVersionRow[];
  brokerView: "topology" | "storage" | "configs";
  brokerStorage: BrokerStorageReplicaRow[];
  brokerStorageTotal: number;
  brokerStorageState: ResourceState;
  brokerStorageError: string;
  brokerMetricsError: string;
  consumerGroupLagError: string;
  brokerConfigs: BrokerConfigRow[];
  brokerConfigsTotal: number;
  brokerConfigsState: ResourceState;
  brokerConfigsError: string;
  selectedBrokerConfigName: string | null;
  selectedGroup: string | null;
  selectedGroupOffsets: GroupOffsetRow[];
	groupOffsetsTotal: number;
	groupOffsetsNextToken: string;
	groupOffsetsTokens: string[];
  groupOffsetsState: ResourceState;
  groupOffsetsError: string;
  groupOffsetsAbort: AbortController | null;
  selectedMessageTopic: string | null;
  selectedMessagePartition: number | null;
  selectedMessageOffset: number | null;
  selectedMessageExpandedField: "key" | "value" | null;
  selectedMessage: MessageRow | null;
  messageDetailState: ResourceState;
  messageDetailError: string;
  messageDetailAbort: AbortController | null;
  messageKeyDisplayMode: MessageDisplayMode;
  messageValueDisplayMode: MessageDisplayMode;
  messageReadPartition: number;
  messageReadStart: "oldest" | "latest" | "offset" | "timestamp";
  messageReadOffset: number;
  messageReadTimestamp: string;
  messageReadLimit: number;
  messageReadMaxBytes: number;
  messageLiveTail: boolean;
  messageReadPaused: boolean;
  messageUnmask: boolean;
  messages: MessageRow[];
  messagesState: ResourceState;
  messagesError: string;
  messagesAbort: AbortController | null;
  auditEvents: AuditEventRow[];
  auditAbort: AbortController | null;
  auditFilters: { principal: string; cluster: string; operation: string; result: "all" | "success" | "failure"; from: string; to: string };
  selectedAuditEventKey: string | null;
  auditState: ResourceState;
  auditError: string;
  schemaSubjects: SchemaSubjectRow[];
  selectedSchemaSubject: string | null;
  schemaVersions: number[];
  selectedSchemaVersion: number | null;
  selectedSchema: SchemaRow | null;
  schemaGlobalCompatibility: string;
  schemaEndpointStatus: string;
  schemaSubjectCompatibility: string;
  schemaSubjectCompatibilityInherited: boolean;
  schemaCapabilityTypes: string[];
  schemaMetadataAdvertised: boolean;
  schemaRuleSetAdvertised: boolean;
  schemaNormalizeAdvertised: boolean;
  schemaCapabilityError: string;
  schemaRestoreSupported: boolean;
  schemaRestoreExplanation: string;
  schemaState: ResourceState;
  schemaDetailState: ResourceState;
  schemaError: string;
  schemaDetailError: string;
  schemaAbort: AbortController | null;
  schemaSummaryAbort: AbortController | null;
  schemaSummaryKey: string;
  schemaSummaryLoadedAt: number;
  schemaDetailAbort: AbortController | null;
  ksqlInfo: KSQLInfoRow | null;
  ksqlObjects: KSQLObjectRow[];
  selectedKSQLObjectName: string | null;
  selectedKSQLDetail: KSQLDetailRow | null;
  selectedKSQLQuery: KSQLQueryResult | null;
  ksqlState: ResourceState;
  ksqlDetailState: ResourceState;
  ksqlError: string;
  ksqlDetailError: string;
  ksqlAbort: AbortController | null;
  ksqlDetailAbort: AbortController | null;
  ksqlEndpoints: PlatformEndpointRow[];
  selectedKSQLEndpointID: string | null;
  connectConnectors: KafkaConnectorRow[];
  connectPlugins: KafkaConnectPluginRow[];
  connectEndpoints: PlatformEndpointRow[];
  selectedConnectEndpointID: string | null;
  connectWorker: KafkaConnectWorkerResponse | null;
  selectedConnectorName: string | null;
  connectState: ResourceState;
  connectError: string;
  connectAbort: AbortController | null;
  acls: ACLRow[];
  selectedACLKey: string | null;
  aclsState: ResourceState;
  aclsError: string;
  aclsAbort: AbortController | null;
  quotas: QuotaRow[];
  selectedQuotaKey: string | null;
  quotasState: ResourceState;
  quotasError: string;
  quotasAbort: AbortController | null;
  scramCredentials: SCRAMRow[];
  selectedSCRAMKey: string | null;
  scramState: ResourceState;
  scramError: string;
  scramAbort: AbortController | null;
  reassignments: ReassignmentRow[];
  selectedReassignmentKey: string | null;
  reassignmentsState: ResourceState;
  reassignmentsError: string;
  reassignmentsAbort: AbortController | null;
  clusterFeatureLevels: ClusterFeatureLevelRow[];
  clusterFeatureEpoch: number;
  selectedClusterFeatureName: string | null;
  clusterFeatureLevelsState: ResourceState;
  clusterFeatureLevelsError: string;
  clusterFeatureLevelsAbort: AbortController | null;
  operations: DurableOperationRow[];
  selectedOperationID: string | null;
  operationsState: ResourceState;
  operationsError: string;
  operationsAbort: AbortController | null;
  shellAbort: AbortController | null;
  filter: string;
  resourceAbort: AbortController | null;
  brokerDetailsAbort: AbortController | null;
  metadataWatch: ResourceWatchState<MetadataWatcher>;
  auditWatch: ResourceWatchState<AuditWatcher>;
  operationWatch: ResourceWatchState<OperationWatcher>;
}

export const state: AppState = {
  data: null,
  activeScreen: "overview",
  clusters: [],
  supportedKafkaVersions: [],
  selectedClusterID: null,
  clusterTestMetrics: [],
  clustersState: "idle",
  clusterTestState: "idle",
  clustersError: "",
  clusterTestError: "",
  clusterConnections: {},
  clusterMembers: [],
  clusterMembersState: "idle",
  clusterMembersError: "",
  clusterMembersAbort: null,
  clustersAbort: null,
  certificateMaterials: [],
  selectedCertificateID: null,
  certificatesState: "idle",
  certificatesError: "",
  certificatesAbort: null,
  connectionMaterialMode: "tls",
  kerberosMaterials: [],
  selectedKerberosMaterialID: null,
  kerberosMaterialsState: "idle",
  kerberosMaterialsError: "",
  kerberosMaterialsAbort: null,
  clusterTestAbort: null,
  settingsSections: [],
  selectedSettingKey: null,
  settingsState: "idle",
  settingsError: "",
  settingsAbort: null,
  rootSession: null,
  rootSessionState: "idle",
  rootSessionError: "",
  oidcSession: null,
  oidcSessionState: "idle",
  oidcSessionError: "",
  accessGroups: [],
  accessRoles: [],
  accessCapabilities: [],
  groupAssignments: [],
  identityPrincipals: [],
  usersView: "users",
  userAccessFilter: "all",
  userRoleSetFilter: "",
  userClusterFilter: "",
  selectedIdentityPrincipalKey: null,
  expandedIdentityPrincipalKey: null,
  effectiveAccess: null,
  selectedPreviewPrincipalKey: null,
  previewEffectiveAccess: null,
  previewEffectiveAccessState: "idle",
  previewEffectiveAccessError: "",
  previewEffectiveAccessAbort: null,
  selectedAccessGroupID: null,
  selectedAccessRoleID: null,
  groupsState: "idle",
  groupsError: "",
  groupsAbort: null,
  selectedTopic: null,
  topicWorkspaceView: "directory",
  selectedTopicDetail: null,
  topicDetailState: "idle",
  topicDetailError: "",
  topicDetailAbort: null,
  topicConsumerGroups: [],
  topicConsumerGroupsState: "idle",
  topicConsumerGroupsError: "",
  topicConsumerGroupsAbort: null,
  selectedBroker: null,
  clusterFeatures: [],
  brokerAPIVersions: [],
  brokerView: "topology",
  brokerStorage: [],
  brokerStorageTotal: 0,
  brokerStorageState: "idle",
  brokerStorageError: "",
  brokerMetricsError: "",
  consumerGroupLagError: "",
  brokerConfigs: [],
  brokerConfigsTotal: 0,
  brokerConfigsState: "idle",
  brokerConfigsError: "",
  selectedBrokerConfigName: null,
  selectedGroup: null,
  selectedGroupOffsets: [],
	groupOffsetsTotal: 0,
	groupOffsetsNextToken: "",
	groupOffsetsTokens: [],
  groupOffsetsState: "idle",
  groupOffsetsError: "",
  groupOffsetsAbort: null,
  selectedMessageTopic: null,
  selectedMessagePartition: null,
  selectedMessageOffset: null,
  selectedMessageExpandedField: null,
  selectedMessage: null,
  messageDetailState: "idle",
  messageDetailError: "",
  messageDetailAbort: null,
  messageKeyDisplayMode: "auto",
  messageValueDisplayMode: "auto",
  messageReadPartition: 0,
  messageReadStart: "oldest",
  messageReadOffset: 0,
  messageReadTimestamp: "",
  messageReadLimit: 50,
  messageReadMaxBytes: 1024 * 1024,
  messageLiveTail: false,
  messageReadPaused: false,
  messageUnmask: false,
  messages: [],
  messagesState: "idle",
  messagesError: "",
  messagesAbort: null,
  auditEvents: [],
  auditAbort: null,
  auditFilters: { principal: "", cluster: "", operation: "", result: "all", from: "", to: "" },
  selectedAuditEventKey: null,
  auditState: "idle",
  auditError: "",
  schemaSubjects: [],
  selectedSchemaSubject: null,
  schemaVersions: [],
  selectedSchemaVersion: null,
  selectedSchema: null,
  schemaGlobalCompatibility: "",
  schemaEndpointStatus: "unknown",
  schemaSubjectCompatibility: "",
  schemaSubjectCompatibilityInherited: false,
  schemaCapabilityTypes: [],
  schemaMetadataAdvertised: false,
  schemaRuleSetAdvertised: false,
  schemaNormalizeAdvertised: false,
  schemaCapabilityError: "",
  schemaRestoreSupported: false,
  schemaRestoreExplanation: "",
  schemaState: "idle",
  schemaDetailState: "idle",
  schemaError: "",
  schemaDetailError: "",
  schemaAbort: null,
  schemaSummaryAbort: null,
  schemaSummaryKey: "",
  schemaSummaryLoadedAt: 0,
  schemaDetailAbort: null,
  ksqlInfo: null,
  ksqlObjects: [],
  selectedKSQLObjectName: null,
  selectedKSQLDetail: null,
  selectedKSQLQuery: null,
  ksqlState: "idle",
  ksqlDetailState: "idle",
  ksqlError: "",
  ksqlDetailError: "",
  ksqlAbort: null,
  ksqlDetailAbort: null,
  ksqlEndpoints: [],
  selectedKSQLEndpointID: null,
  connectConnectors: [],
  connectPlugins: [],
  connectEndpoints: [],
  selectedConnectEndpointID: null,
  connectWorker: null,
  selectedConnectorName: null,
  connectState: "idle",
  connectError: "",
  connectAbort: null,
  acls: [],
  selectedACLKey: null,
  aclsState: "idle",
  aclsError: "",
  aclsAbort: null,
  quotas: [],
  selectedQuotaKey: null,
  quotasState: "idle",
  quotasError: "",
  quotasAbort: null,
  scramCredentials: [],
  selectedSCRAMKey: null,
  scramState: "idle",
  scramError: "",
  scramAbort: null,
  reassignments: [],
  selectedReassignmentKey: null,
  reassignmentsState: "idle",
  reassignmentsError: "",
  reassignmentsAbort: null,
  clusterFeatureLevels: [],
  clusterFeatureEpoch: -1,
  selectedClusterFeatureName: null,
  clusterFeatureLevelsState: "idle",
  clusterFeatureLevelsError: "",
  clusterFeatureLevelsAbort: null,
  operations: [],
  selectedOperationID: null,
  operationsState: "idle",
  operationsError: "",
  operationsAbort: null,
  shellAbort: null,
  filter: "",
  resourceAbort: null,
  brokerDetailsAbort: null,
  metadataWatch: {
    state: "idle",
    lastUpdate: null,
    errorMessage: "",
    connection: null,
  },
  auditWatch: {
    state: "idle",
    lastUpdate: null,
    errorMessage: "",
    connection: null,
  },
  operationWatch: {
    state: "idle",
    lastUpdate: null,
    errorMessage: "",
    connection: null,
  },
};
