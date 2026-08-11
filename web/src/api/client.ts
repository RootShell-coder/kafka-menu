import type {
  AuditListResponse,
  ACLsResponse,
  ACLRow,
  ACLDeleteResponse,
  BrokersResponse,
  BrokerRefreshResponse,
  BrokerFeaturesResponse,
  ClusterFeatureLevelsResponse,
  ClusterFeatureUpdateInput,
  ClusterFeatureUpdatePreviewResponse,
  BrokerStorageResponse,
  BrokerConfigsResponse,
  OperationResponse,
  ClusterImportResponse,
  ClusterListResponse,
  ClusterMemberListResponse,
  ClusterRequest,
  ClusterResponse,

  CertificateMaterialListResponse,
  CertificateMaterialResponse,
  KerberosMaterialListResponse,
  KerberosMaterialResponse,
  ClusterTLSMaterialsResponse,
  ClusterKerberosSettingsResponse,
  ClusterTestResponse,
  CreateTopicRequest,
  CreatePartitionsRequest,
  AlterTopicConfigsRequest,
  CapabilityCatalogResponse,
  AccessGroupRequest,
  EffectiveAccessResponse,
  GroupResponse,
  IdentityPrincipalListResponse,
  GroupsResponse,
  RolesResponse,
  RoleResponse,
  AccessRoleRequest,
  AccessRoleCloneRequest,
  RoleUsageResponse,
  KSQLDetailResponse,
  KSQLInfoResponse,
  KSQLObjectsResponse,
  KSQLQueryResponse,
  QuotasResponse,
  AlterClientQuotaRequest,
  ReassignmentsResponse,
  ReassignmentChangeRequest,
  ReassignmentPlanResponse,
  DurableOperationResponse,
  OperationsResponse,
  SCRAMResponse,
  SettingsResponse,
  RootSessionResponse,
  OIDCSessionResponse,
  TopicDetailResponse,
  TopicsResponse,
} from "./types";
import { loadJSON, sendRequest } from "./request";
import { listQuery, type ListPageParams } from "./pagination";
export type { ListPageParams } from "./pagination";
export * from "./message-client";
export * from "./message-masking-client";
export * from "./schema-client";
export * from "./ksqldb-client";
export * from "./platform-endpoint-client";
export * from "./kafka-connect-client";
export * from "./consumer-group-client";
export * from "./bootstrap-client";

export async function loadClusters(signal?: AbortSignal): Promise<ClusterListResponse> {
  return loadJSON<ClusterListResponse>("/api/v1/clusters", signal);
}

export async function loadClusterMembers(id: string, signal?: AbortSignal): Promise<ClusterMemberListResponse> {
  return loadJSON<ClusterMemberListResponse>(`/api/v1/clusters/${encodeURIComponent(id)}/members`, signal);
}

export async function assignClusterMember(id: string, principalSource: string, principalID: string, signal?: AbortSignal): Promise<void> {
  await sendRequest(`/api/v1/clusters/${encodeURIComponent(id)}/members`, signal, {
    method: "PUT",
    body: JSON.stringify({ principal_source: principalSource, principal_id: principalID }),
  });
}

export async function removeClusterMember(id: string, principalSource: string, principalID: string, signal?: AbortSignal): Promise<void> {
  await sendRequest(`/api/v1/clusters/${encodeURIComponent(id)}/members`, signal, {
    method: "DELETE",
    body: JSON.stringify({ principal_source: principalSource, principal_id: principalID }),
  });
}

export async function loadCertificateMaterials(signal?: AbortSignal): Promise<CertificateMaterialListResponse> {
  return loadJSON<CertificateMaterialListResponse>("/api/v1/certificates", signal);
}

export async function addCertificateMaterial(id: string, kind: string, materialBase64: string, signal?: AbortSignal): Promise<CertificateMaterialResponse> {
  return loadJSON<CertificateMaterialResponse>("/api/v1/certificates", signal, { method: "POST", body: JSON.stringify({ id, kind, material_base64: materialBase64 }) });
}

export async function replaceCertificateMaterial(id: string, materialBase64: string, signal?: AbortSignal): Promise<CertificateMaterialResponse> {
  return loadJSON<CertificateMaterialResponse>(`/api/v1/certificates/${encodeURIComponent(id)}`, signal, { method: "PUT", body: JSON.stringify({ material_base64: materialBase64 }) });
}

export async function deleteCertificateMaterial(id: string, signal?: AbortSignal): Promise<void> {
  await sendRequest(`/api/v1/certificates/${encodeURIComponent(id)}`, signal, { method: "DELETE" });
}

export async function loadKerberosMaterials(signal?: AbortSignal): Promise<KerberosMaterialListResponse> {
  return loadJSON<KerberosMaterialListResponse>("/api/v1/kerberos-materials", signal);
}

export async function addKerberosMaterial(id: string, kind: string, materialBase64: string, signal?: AbortSignal): Promise<KerberosMaterialResponse> {
  return loadJSON<KerberosMaterialResponse>("/api/v1/kerberos-materials", signal, { method: "POST", body: JSON.stringify({ id, kind, material_base64: materialBase64 }) });
}

export async function replaceKerberosMaterial(id: string, materialBase64: string, signal?: AbortSignal): Promise<KerberosMaterialResponse> {
  return loadJSON<KerberosMaterialResponse>(`/api/v1/kerberos-materials/${encodeURIComponent(id)}`, signal, { method: "PUT", body: JSON.stringify({ material_base64: materialBase64 }) });
}

export async function deleteKerberosMaterial(id: string, signal?: AbortSignal): Promise<void> {
  await sendRequest(`/api/v1/kerberos-materials/${encodeURIComponent(id)}`, signal, { method: "DELETE" });
}

export async function loadClusterTLSMaterials(id: string, signal?: AbortSignal): Promise<ClusterTLSMaterialsResponse> {
  return loadJSON<ClusterTLSMaterialsResponse>(`/api/v1/clusters/${encodeURIComponent(id)}/tls-materials`, signal);
}

export async function loadClusterKerberosSettings(id: string, signal?: AbortSignal): Promise<ClusterKerberosSettingsResponse> {
  return loadJSON<ClusterKerberosSettingsResponse>(`/api/v1/clusters/${encodeURIComponent(id)}/kerberos-settings`, signal);
}

export async function testClusterConnection(id: string, signal?: AbortSignal): Promise<ClusterTestResponse> {
  return loadJSON<ClusterTestResponse>(`/api/v1/clusters/${encodeURIComponent(id)}/test-connection`, signal, { method: "POST" });
}

export async function saveCluster(request: ClusterRequest, existingID?: string, signal?: AbortSignal): Promise<ClusterResponse> {
  const path = existingID ? `/api/v1/clusters/${encodeURIComponent(existingID)}` : "/api/v1/clusters";
  return loadJSON<ClusterResponse>(path, signal, {
    method: existingID ? "PUT" : "POST",
    body: JSON.stringify(request),
  });
}

export async function deleteCluster(id: string, signal?: AbortSignal): Promise<void> {
  await sendRequest(`/api/v1/clusters/${encodeURIComponent(id)}`, signal, { method: "DELETE" });
}

export async function selectCluster(id: string, signal?: AbortSignal): Promise<ClusterResponse> {
  return loadJSON<ClusterResponse>(`/api/v1/clusters/${encodeURIComponent(id)}/select`, signal, { method: "POST" });
}

export async function exportClusters(signal?: AbortSignal): Promise<ClusterListResponse> {
  return loadJSON<ClusterListResponse>("/api/v1/clusters/export", signal);
}

export async function importClusters(clusters: ClusterRequest[], signal?: AbortSignal): Promise<ClusterImportResponse> {
  return loadJSON<ClusterImportResponse>("/api/v1/clusters/import", signal, {
    method: "POST",
    body: JSON.stringify({ clusters }),
  });
}

export async function loadSettings(signal?: AbortSignal): Promise<SettingsResponse> {
  return loadJSON<SettingsResponse>("/api/v1/settings", signal);
}

export async function loadAccessCapabilities(signal?: AbortSignal): Promise<CapabilityCatalogResponse> {
  return loadJSON<CapabilityCatalogResponse>("/api/v1/access/capabilities", signal);
}

export async function loadAccessGroups(signal?: AbortSignal): Promise<GroupsResponse> {
  return loadJSON<GroupsResponse>("/api/v1/access/groups", signal);
}

export async function loadAccessRoles(signal?: AbortSignal): Promise<RolesResponse> {
	return loadJSON<RolesResponse>("/api/v1/access/roles", signal);
}

export async function saveAccessRole(request: AccessRoleRequest, id = "", signal?: AbortSignal): Promise<RoleResponse> {
	const path=id ? `/api/v1/access/roles/${encodeURIComponent(id)}` : "/api/v1/access/roles";
	return loadJSON<RoleResponse>(path, signal, {method: id ? "PUT" : "POST", body: JSON.stringify(request)});
}

export async function deleteAccessRole(id: string, signal?: AbortSignal): Promise<void> {
	await sendRequest(`/api/v1/access/roles/${encodeURIComponent(id)}`, signal, {method:"DELETE"});
}

export async function loadAccessRoleUsage(id: string, signal?: AbortSignal): Promise<RoleUsageResponse> {
	return loadJSON<RoleUsageResponse>(`/api/v1/access/roles/${encodeURIComponent(id)}/usage`, signal);
}

export async function cloneAccessRole(sourceID: string, request: AccessRoleCloneRequest, signal?: AbortSignal): Promise<RoleResponse> {
	return loadJSON<RoleResponse>(`/api/v1/access/roles/${encodeURIComponent(sourceID)}/clone`, signal, {method:"POST", body:JSON.stringify(request)});
}

export async function archiveAccessRole(id: string, signal?: AbortSignal): Promise<void> {
	await sendRequest(`/api/v1/access/roles/${encodeURIComponent(id)}/archive`, signal, {method:"POST", body:JSON.stringify({confirmation:`ARCHIVE ROLE ${id}`})});
}

export async function saveAccessGroup(request: AccessGroupRequest, id?: string, signal?: AbortSignal): Promise<GroupResponse> {
  const path = id ? `/api/v1/access/groups/${encodeURIComponent(id)}` : "/api/v1/access/groups";
  return loadJSON<GroupResponse>(path, signal, {
    method: id ? "PUT" : "POST",
    body: JSON.stringify(request),
  });
}

export async function deleteAccessGroup(id: string, signal?: AbortSignal): Promise<void> {
  await sendRequest(`/api/v1/access/groups/${encodeURIComponent(id)}`, signal, { method: "DELETE" });
}

export async function loadEffectiveAccess(signal?: AbortSignal): Promise<EffectiveAccessResponse> {
  return loadJSON<EffectiveAccessResponse>("/api/v1/access/effective", signal);
}

export async function loadEffectiveAccessPreview(source: string, principalID: string, signal?: AbortSignal): Promise<EffectiveAccessResponse> {
  const query = new URLSearchParams({ source, principal_id: principalID });
  return loadJSON<EffectiveAccessResponse>(`/api/v1/access/effective?${query}`, signal);
}

export async function loadRootSession(signal?: AbortSignal): Promise<RootSessionResponse> {
  return loadJSON<RootSessionResponse>("/api/v1/root/session", signal);
}

export async function loginRoot(password: string, signal?: AbortSignal): Promise<RootSessionResponse> {
  return loadJSON<RootSessionResponse>("/api/v1/root/session", signal, {
    method: "POST",
    body: JSON.stringify({ password }),
  });
}

export async function logoutRoot(signal?: AbortSignal): Promise<RootSessionResponse> {
  return loadJSON<RootSessionResponse>("/api/v1/root/session", signal, { method: "DELETE" });
}

export async function rotateRootPassword(currentPassword: string, newPassword: string, signal?: AbortSignal): Promise<RootSessionResponse> {
  return loadJSON<RootSessionResponse>("/api/v1/root/session", signal, {
    method: "PUT",
    body: JSON.stringify({ current_password: currentPassword, new_password: newPassword }),
  });
}

export async function loadOIDCSession(signal?: AbortSignal): Promise<OIDCSessionResponse> {
  return loadJSON<OIDCSessionResponse>("/api/v1/oidc/session", signal);
}

export async function logoutOIDC(signal?: AbortSignal): Promise<OIDCSessionResponse> {
  return loadJSON<OIDCSessionResponse>("/api/v1/oidc/session", signal, { method: "DELETE" });
}

export async function loadIdentityPrincipals(params: ListPageParams, signal?: AbortSignal): Promise<IdentityPrincipalListResponse> {
  return loadJSON<IdentityPrincipalListResponse>(`/api/v1/access/principals?${listQuery(params)}`, signal);
}

export async function deleteIdentityPrincipal(source: string, principalID: string, confirmation: string, signal?: AbortSignal): Promise<void> {
	await sendRequest(`/api/v1/access/principals/${encodeURIComponent(source)}/${encodeURIComponent(principalID)}`, signal, { method: "DELETE", body: JSON.stringify({confirmation}) });
}

export async function replacePrincipalGroups(source: string, principalID: string, groupIDs: string[], signal?: AbortSignal): Promise<void> {
	await sendRequest(`/api/v1/access/users/${encodeURIComponent(source)}/${encodeURIComponent(principalID)}/groups`, signal, {
		method: "PUT",
		body: JSON.stringify({ group_ids: groupIDs }),
	});
}

export async function loadBrokers(signal?: AbortSignal): Promise<BrokersResponse> {
  return loadJSON<BrokersResponse>("/api/v1/brokers", signal);
}

export async function triggerBrokerRefresh(signal?: AbortSignal): Promise<BrokerRefreshResponse> {
  return loadJSON<BrokerRefreshResponse>("/api/v1/brokers/refresh", signal, { method: "POST" });
}

export async function loadBrokerFeatures(signal?: AbortSignal): Promise<BrokerFeaturesResponse> {
  return loadJSON<BrokerFeaturesResponse>("/api/v1/brokers/features", signal);
}
export async function loadClusterFeatureLevels(signal?: AbortSignal): Promise<ClusterFeatureLevelsResponse> { return loadJSON<ClusterFeatureLevelsResponse>("/api/v1/cluster-features", signal); }
export async function previewClusterFeatureUpdates(updates: ClusterFeatureUpdateInput[], signal?: AbortSignal): Promise<ClusterFeatureUpdatePreviewResponse> { return loadJSON<ClusterFeatureUpdatePreviewResponse>("/api/v1/cluster-features/preview", signal, {method:"POST",body:JSON.stringify({updates})}); }
export async function applyClusterFeatureUpdates(previewToken:string,confirmation:string,idempotencyKey:string,signal?:AbortSignal):Promise<DurableOperationResponse>{return loadJSON<DurableOperationResponse>("/api/v1/cluster-features/apply",signal,{method:"POST",headers:{"Idempotency-Key":idempotencyKey},body:JSON.stringify({preview_token:previewToken,confirmation})});}

export async function loadBrokerStorage(brokerID: number, pageSize: number, pageToken = "", signal?: AbortSignal): Promise<BrokerStorageResponse> {
  const query = new URLSearchParams({ broker_id: String(brokerID), page_size: String(pageSize), timeout_ms: "30000" });
  if (pageToken) query.set("page_token", pageToken);
  return loadJSON<BrokerStorageResponse>(`/api/v1/brokers/storage?${query}`, signal);
}

export async function loadBrokerConfigs(brokerID: number, filter: string, pageSize: number, pageToken = "", signal?: AbortSignal): Promise<BrokerConfigsResponse> {
  const query = new URLSearchParams({ broker_id: String(brokerID), page_size: String(pageSize), timeout_ms: "30000" });
  if (filter) query.set("filter", filter); if (pageToken) query.set("page_token", pageToken);
  return loadJSON<BrokerConfigsResponse>(`/api/v1/brokers/configs?${query}`, signal);
}

export async function alterBrokerConfigs(request: { broker_ids: number[]; set: Record<string, string>; delete: string[]; validate_only: boolean }, idempotencyKey = "", signal?: AbortSignal): Promise<OperationResponse> {
	const headers = idempotencyKey ? { "Idempotency-Key": idempotencyKey } : undefined;
	return loadJSON<OperationResponse>("/api/v1/brokers/configs", signal, { method: "PATCH", headers, body: JSON.stringify(request) });
}

export async function loadTopics(params: { pageSize: number; pageToken: string; filter: string; sort: string; order: "asc" | "desc" }, signal?: AbortSignal): Promise<TopicsResponse> {
	const query = new URLSearchParams({ page_size: String(params.pageSize), filter: params.filter, sort: params.sort, order: params.order });
	if (params.pageToken) query.set("page_token", params.pageToken);
	return loadJSON<TopicsResponse>(`/api/v1/topics?${query}`, signal);
}

export async function loadTopicDetail(name: string, signal?: AbortSignal): Promise<TopicDetailResponse> {
  return loadJSON<TopicDetailResponse>(`/api/v1/topics/${encodeURIComponent(name)}`, signal);
}

export async function createTopic(request: CreateTopicRequest, idempotencyKey = "", signal?: AbortSignal): Promise<OperationResponse> {
  return loadJSON<OperationResponse>("/api/v1/topics", signal, { method: "POST", headers: mutationHeaders(idempotencyKey), body: JSON.stringify(request) });
}

export async function deleteTopic(name: string, confirmTopic: string, idempotencyKey = "", signal?: AbortSignal): Promise<OperationResponse> {
  return loadJSON<OperationResponse>(`/api/v1/topics/${encodeURIComponent(name)}`, signal, { method: "DELETE", headers: mutationHeaders(idempotencyKey), body: JSON.stringify({ confirm_topic: confirmTopic }) });
}

export async function createTopicPartitions(name: string, request: CreatePartitionsRequest, idempotencyKey = "", signal?: AbortSignal): Promise<OperationResponse> {
  return loadJSON<OperationResponse>(`/api/v1/topics/${encodeURIComponent(name)}/partitions`, signal, { method: "POST", headers: mutationHeaders(idempotencyKey), body: JSON.stringify(request) });
}

export async function alterTopicConfigs(name: string, request: AlterTopicConfigsRequest, idempotencyKey = "", signal?: AbortSignal): Promise<OperationResponse> {
  return loadJSON<OperationResponse>(`/api/v1/topics/${encodeURIComponent(name)}/configs`, signal, { method: "PATCH", headers: mutationHeaders(idempotencyKey), body: JSON.stringify(request) });
}

function mutationHeaders(idempotencyKey: string): Record<string, string> | undefined { return idempotencyKey ? { "Idempotency-Key": idempotencyKey } : undefined; }

export interface AuditListParams extends ListPageParams { principal: string; cluster: string; operation: string; result: "all" | "success" | "failure"; from: string; to: string; }
export async function loadAuditEvents(params: AuditListParams, signal?: AbortSignal): Promise<AuditListResponse> {
  const query = new URLSearchParams(listQuery(params));
  if (params.principal) query.set("principal", params.principal);
  if (params.cluster) query.set("cluster", params.cluster);
  if (params.operation) query.set("operation", params.operation);
  if (params.result !== "all") query.set("result", params.result);
  if (params.from) query.set("from", params.from);
  if (params.to) query.set("to", params.to);
  return loadJSON<AuditListResponse>(`/api/v1/audit?${query}`, signal);
}

export async function loadACLs(params: ListPageParams, signal?: AbortSignal): Promise<ACLsResponse> {
	return loadJSON<ACLsResponse>(`/api/v1/acls?${listQuery(params)}`, signal);
}

export async function createACLs(bindings: ACLRow[], idempotencyKey: string, signal?: AbortSignal): Promise<OperationResponse> {
  return loadJSON<OperationResponse>("/api/v1/acls", signal, { method: "POST", headers: mutationHeaders(idempotencyKey), body: JSON.stringify({ bindings }) });
}

export async function previewDeleteACL(binding: ACLRow, signal?: AbortSignal): Promise<ACLDeleteResponse> {
  return loadJSON<ACLDeleteResponse>("/api/v1/acls/delete-preview", signal, { method: "POST", body: JSON.stringify({ binding }) });
}

export async function applyDeleteACL(previewToken: string, confirmation: string, idempotencyKey: string, signal?: AbortSignal): Promise<ACLDeleteResponse> {
  return loadJSON<ACLDeleteResponse>("/api/v1/acls", signal, { method: "DELETE", headers: mutationHeaders(idempotencyKey), body: JSON.stringify({ preview_token: previewToken, confirmation }) });
}

export async function loadQuotas(params: ListPageParams, signal?: AbortSignal): Promise<QuotasResponse> {
	return loadJSON<QuotasResponse>(`/api/v1/quotas?${listQuery(params)}`, signal);
}

export async function alterClientQuota(request: AlterClientQuotaRequest, idempotencyKey = "", signal?: AbortSignal): Promise<OperationResponse> {
	return loadJSON<OperationResponse>("/api/v1/quotas", signal, { method: "PATCH", headers: mutationHeaders(idempotencyKey), body: JSON.stringify(request) });
}

export async function loadSCRAM(params: ListPageParams, signal?: AbortSignal): Promise<SCRAMResponse> {
	return loadJSON<SCRAMResponse>(`/api/v1/scram?${listQuery(params)}`, signal);
}

export async function upsertSCRAMCredential(user: string, mechanism: string, iterations: number, passwordBase64: string, idempotencyKey: string, signal?: AbortSignal): Promise<OperationResponse> {
  return loadJSON<OperationResponse>("/api/v1/scram", signal, { method: "POST", headers: mutationHeaders(idempotencyKey), body: JSON.stringify({ user, mechanism, iterations, password_base64: passwordBase64 }) });
}

export async function deleteSCRAMCredential(user: string, mechanism: string, confirmation: string, idempotencyKey: string, signal?: AbortSignal): Promise<OperationResponse> {
  return loadJSON<OperationResponse>("/api/v1/scram", signal, { method: "DELETE", headers: mutationHeaders(idempotencyKey), body: JSON.stringify({ user, mechanism, confirmation }) });
}

export async function loadReassignments(params: ListPageParams, signal?: AbortSignal): Promise<ReassignmentsResponse> {
	return loadJSON<ReassignmentsResponse>(`/api/v1/reassignments?${listQuery(params)}`, signal);
}

export async function previewReassignment(topic: string, changes: ReassignmentChangeRequest[], signal?: AbortSignal): Promise<ReassignmentPlanResponse> {
  return loadJSON<ReassignmentPlanResponse>("/api/v1/reassignments/preview", signal, { method: "POST", body: JSON.stringify({ topic, changes }) });
}

export async function startReassignment(previewToken: string, confirmTopic: string, idempotencyKey: string, signal?: AbortSignal): Promise<DurableOperationResponse> {
  return loadJSON<DurableOperationResponse>("/api/v1/reassignments/start", signal, { method: "POST", headers: { "Idempotency-Key": idempotencyKey }, body: JSON.stringify({ preview_token: previewToken, confirm_topic: confirmTopic }) });
}

export async function cancelReassignment(topic: string, partitions: number[], confirmation: string, idempotencyKey: string, signal?: AbortSignal): Promise<DurableOperationResponse> {
  return loadJSON<DurableOperationResponse>("/api/v1/reassignments/cancel", signal, { method: "POST", headers: { "Idempotency-Key": idempotencyKey }, body: JSON.stringify({ topic, partitions, confirmation }) });
}

export async function loadOperations(params: ListPageParams, signal?: AbortSignal): Promise<OperationsResponse> {
	return loadJSON<OperationsResponse>(`/api/v1/operations?${listQuery(params)}`, signal);
}

export async function electPreferredLeaders(topic: string, partitions: number[], confirmation: string, idempotencyKey: string, signal?: AbortSignal): Promise<DurableOperationResponse> {
  return loadJSON<DurableOperationResponse>("/api/v1/leadership/preferred", signal, { method: "POST", headers: { "Idempotency-Key": idempotencyKey }, body: JSON.stringify({ topic, partitions, confirmation }) });
}

export async function electUncleanLeaders(topic: string, partitions: number[], confirmation: string, idempotencyKey: string, signal?: AbortSignal): Promise<DurableOperationResponse> {
	return loadJSON<DurableOperationResponse>("/api/v1/leadership/unclean", signal, { method: "POST", headers: { "Idempotency-Key": idempotencyKey }, body: JSON.stringify({ topic, partitions, confirmation }) });
}

export async function loadKSQLInfo(signal?: AbortSignal): Promise<KSQLInfoResponse> {
  return loadJSON<KSQLInfoResponse>("/api/v1/ksqldb/info", signal);
}

export async function loadKSQLObjects(params: ListPageParams, signal?: AbortSignal): Promise<KSQLObjectsResponse> {
  return loadJSON<KSQLObjectsResponse>(`/api/v1/ksqldb/objects?${listQuery(params)}`, signal);
}

export async function loadKSQLSourceDetail(source: string, signal?: AbortSignal): Promise<KSQLDetailResponse> {
  return loadJSON<KSQLDetailResponse>(`/api/v1/ksqldb/sources/${encodeURIComponent(source)}`, signal);
}

export async function loadKSQLQueryDetail(queryID: string, signal?: AbortSignal): Promise<KSQLDetailResponse> {
  return loadJSON<KSQLDetailResponse>(`/api/v1/ksqldb/queries/${encodeURIComponent(queryID)}`, signal);
}

export async function loadKSQLPullQuery(source: string, limit: number, signal?: AbortSignal): Promise<KSQLQueryResponse> {
  const query = new URLSearchParams({ source, limit: String(limit) });
  return loadJSON<KSQLQueryResponse>(`/api/v1/ksqldb/query?${query}`, signal);
}
