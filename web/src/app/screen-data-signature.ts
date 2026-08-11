import type { ScreenKey } from "./state";
import { state } from "./state";

const keys: Record<ScreenKey, string[]> = {
  overview: ["clusterFeatures"], topics: ["topicWorkspaceView", "selectedTopic", "selectedTopicDetail", "topicConsumerGroups", "messages", "selectedMessagePartition", "selectedMessageOffset", "selectedMessageExpandedField", "clusterFeatures"],
  brokers: ["selectedBroker", "brokerView", "brokerStorage", "brokerConfigs", "brokerMetricsError", "clusterFeatures"],
  "consumer-groups": ["selectedGroup", "selectedGroupOffsets", "consumerGroupLagError", "clusterFeatures"],
  messages: ["selectedMessageTopic", "selectedMessagePartition", "selectedMessageOffset", "selectedMessageExpandedField", "messages", "messagesError", "clusterFeatures"],
  audit: ["auditEvents", "auditError"], "schema-registry": ["schemaSubjects", "selectedSchemaSubject", "schemaVersions", "selectedSchema", "schemaError"],
  ksql: ["ksqlInfo", "ksqlObjects", "selectedKSQLObjectName", "selectedKSQLDetail", "selectedKSQLQuery", "ksqlError"],
  "kafka-connect": ["connectConnectors", "connectPlugins", "connectEndpoints", "selectedConnectEndpointID", "connectWorker", "selectedConnectorName", "connectError"],
  acls: ["acls", "selectedACLKey", "aclsError"], quotas: ["quotas", "selectedQuotaKey", "quotasError"],
  scram: ["scramCredentials", "selectedSCRAMKey", "scramError"],
  reassignments: ["reassignments", "selectedReassignmentKey", "reassignmentsError", "clusterFeatures"],
  features: ["clusterFeatureLevels", "clusterFeatureEpoch", "selectedClusterFeatureName", "clusterFeatureLevelsError"],
  operations: ["operations", "selectedOperationID", "operationsError"],
  clusters: ["clusters", "selectedClusterID", "clusterConnections", "clusterMembers", "clustersError"],
  certificates: ["connectionMaterialMode", "certificateMaterials", "kerberosMaterials", "certificatesError", "kerberosMaterialsError"],
  users: ["identityPrincipals", "accessGroups", "accessRoles", "groupAssignments", "selectedIdentityPrincipalKey", "expandedIdentityPrincipalKey", "groupsError"],
  groups: ["identityPrincipals", "accessGroups", "accessRoles", "groupAssignments", "selectedAccessGroupID", "groupsError"],
  roles: ["accessGroups", "accessRoles", "selectedAccessRoleID", "groupsError"], settings: ["settingsSections", "settingsError"],
};

const compactFields: Record<string, string[]> = {
  messages: ["topic", "partition", "offset", "timestamp", "key_size", "value_size", "key_masked", "value_masked", "truncated"],
  selectedGroupOffsets: ["group_id", "topic", "partition", "current", "log_end", "lag", "error_message"],
  identityPrincipals: ["source", "id", "email", "username", "active", "suspended", "last_activity_at", "updated_at"],
  accessGroups: ["id", "name", "version", "archived", "updated_at"], accessRoles: ["id", "name", "version", "archived", "updated_at"],
  groupAssignments: ["principal_source", "principal_id", "group_id", "role_set_id", "cluster_id", "updated_at"],
  schemaSubjects: ["name", "latest_version", "latest_id", "schema_type", "compatibility", "reference_count", "error_message"],
  selectedSchema: ["subject", "version", "id", "schema_type"],
  selectedKSQLQuery: ["columns", "rows"],
};

export function screenDataSignature(screen = state.activeScreen): string {
  const source = state as unknown as Record<string, unknown>;
  const data = state.data;
  const activeData = data ? {
    cluster: [data.active_cluster?.id, data.active_cluster?.readonly, data.active_cluster?.enabled],
    topics: screen === "overview" || screen === "topics" ? project(data.topics, ["name", "partitions", "replication", "internal", "cleanup", "retention"]) : undefined,
    brokers: screen === "brokers" ? project(data.brokers, ["id", "connected", "status_stale", "latency_ms", "addr", "controller", "leader_count", "preferred_leader_count", "replica_count", "lagging_replica_count", "total_offset_lag", "max_offset_lag", "replica_size_bytes", "total_bytes", "usable_bytes"]) : undefined,
    groups: screen === "consumer-groups" ? project(data.consumer_groups, ["group_id", "state", "protocol_type", "protocol", "members", "lag_available", "offset_count", "total_lag"]) : undefined,
    metrics: screen === "overview" ? project(data.metrics, ["label", "value", "detail"]) : undefined,
    error: data.error_message,
  } : null;
  return JSON.stringify([screen, activeData, keys[screen].map((key) => compactValue(key, source[key]))]);
}

function compactValue(key: string, value: unknown): unknown {
  const fields = compactFields[key];
  if (fields) {
    const projected = project(value, fields);
    if (key === "selectedKSQLQuery" && isRecord(value)) return [projected, Array.isArray(value.rows) ? value.rows.length : 0];
    return projected;
  }
  return value;
}

function project(value: unknown, fields: string[]): unknown {
  if (Array.isArray(value)) return value.map((row) => projectRow(row, fields));
  return projectRow(value, fields);
}

function projectRow(value: unknown, fields: string[]): unknown {
  if (!isRecord(value)) return value;
  return fields.map((field) => {
    const item = value[field];
    if (Array.isArray(item)) return item.length;
    if (isRecord(item)) return Object.keys(item).length;
    return item;
  });
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}
