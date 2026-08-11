import type { ClusterKerberosSettingsResponse, ClusterRequest, ClusterRow, SASLCredentialsRequest } from "../api/types";
import { normalizeSASLMechanism } from "./cluster-options";
import { deleteCluster, loadCertificateMaterials, loadClusterKerberosSettings, loadClusterTLSMaterials, loadKerberosMaterials, saveCluster } from "../api/client";
import { confirmDangerAction } from "./confirm";
import { elements } from "./dom";
import { setStatus } from "./render";
import { state } from "./state";

let editingClusterID: string | null = null;
let editingKerberosSettings: ClusterKerberosSettingsResponse | null = null;

export async function showCreateClusterDialog(): Promise<void> {
  editingClusterID = null;
  editingKerberosSettings = null;
  elements.clusterEditorForm.reset();
  populateKafkaVersionOptions("");
  elements.clusterEditorTitle.textContent = "Create cluster";
  elements.clusterEditorID.disabled = false;
  elements.clusterEditorReadOnly.checked = true;
  elements.clusterEditorEnabled.checked = true;
  elements.clusterEditorEnabled.disabled = false;
  elements.clusterEditorError.textContent = "";
  await populateConnectionMaterialOptions();
  updateTLSMaterialVisibility();
  updateSASLCredentialVisibility();
  elements.clusterEditorDialog.showModal();
  elements.clusterEditorID.focus();
}

export async function showEditSelectedClusterDialog(): Promise<void> {
  const cluster = selectedCluster();
  if (!cluster) {
    return;
  }
  editingClusterID = cluster.id;
  editingKerberosSettings = null;
  elements.clusterEditorForm.reset();
  populateKafkaVersionOptions(cluster.kafka_version);
  elements.clusterEditorTitle.textContent = `Edit ${cluster.name || cluster.id}`;
  elements.clusterEditorID.value = cluster.id;
  elements.clusterEditorID.disabled = true;
  elements.clusterEditorName.value = cluster.name;
  elements.clusterEditorBootstrap.value = cluster.bootstrap_servers.join("\n");
  elements.clusterEditorTLS.checked = cluster.tls_enabled;
  elements.clusterEditorTLSServerName.value = cluster.tls_server_name ?? "";
  elements.clusterEditorTLSMinVersion.value = cluster.tls_min_version ?? "";
  const mechanism = normalizeSASLMechanism(cluster.sasl_mechanism);
  elements.clusterEditorSASL.value = mechanism ?? "";
  elements.clusterEditorKafkaVersion.value = cluster.kafka_version;
  elements.clusterEditorClientID.value = cluster.client_id ?? "";
  elements.clusterEditorRackID.value = cluster.rack_id ?? "";
  elements.clusterEditorMetadataRefresh.value = optionalNumber(cluster.metadata_refresh_ms);
  elements.clusterEditorMetadataRetries.value = optionalNumber(cluster.metadata_retry_max);
  elements.clusterEditorMetadataBackoff.value = optionalNumber(cluster.metadata_backoff_ms);
  elements.clusterEditorDialTimeout.value = optionalNumber(cluster.dial_timeout_ms);
  elements.clusterEditorReadTimeout.value = optionalNumber(cluster.read_timeout_ms);
  elements.clusterEditorWriteTimeout.value = optionalNumber(cluster.write_timeout_ms);
  elements.clusterEditorProduceAcks.value = cluster.produce_required_acks ?? "";
  elements.clusterEditorProduceIdempotence.value = cluster.produce_idempotence ?? "";
  elements.clusterEditorProduceRetries.value = optionalNumber(cluster.produce_retry_max);
  elements.clusterEditorProduceBackoff.value = optionalNumber(cluster.produce_retry_backoff_ms);
  elements.clusterEditorProduceCompression.value = cluster.produce_compression ?? "";
  elements.clusterEditorProducePartitioner.value = cluster.produce_partitioner ?? "";
  elements.clusterEditorProduceRecordBytes.value = optionalNumber(cluster.produce_max_record_bytes);
  elements.clusterEditorProduceRequestBytes.value = optionalNumber(cluster.produce_max_request_bytes);
  elements.clusterEditorDescription.value = cluster.description ?? "";
  elements.clusterEditorReadOnly.checked = cluster.readonly;
  elements.clusterEditorEnabled.checked = cluster.enabled;
  elements.clusterEditorEnabled.disabled = cluster.active;
  elements.clusterEditorError.textContent = mechanism === null
    ? `Stored SASL mechanism ${cluster.sasl_mechanism} is unsupported. Select a supported mechanism before saving.`
    : "";
  try {
    await populateConnectionMaterialOptions();
    const [tlsRefs, kerberosSettings] = await Promise.all([
      loadClusterTLSMaterials(cluster.id),
      mechanism === "GSSAPI" ? loadClusterKerberosSettings(cluster.id) : Promise.resolve(null),
    ]);
    elements.clusterEditorCARef.value = tlsRefs.ca_ref;
    elements.clusterEditorClientCertRef.value = tlsRefs.client_cert_ref;
    elements.clusterEditorClientKeyRef.value = tlsRefs.client_key_ref;
    if (kerberosSettings) applyKerberosSettings(kerberosSettings);
  } catch (error) {
    elements.clusterEditorError.textContent = errorMessage(error);
  }
  updateTLSMaterialVisibility();
  updateSASLCredentialVisibility();
  elements.clusterEditorDialog.showModal();
  elements.clusterEditorName.focus();
}

export function closeClusterEditorDialog(): void {
  editingClusterID = null;
  editingKerberosSettings = null;
  elements.clusterEditorError.textContent = "";
  elements.clusterEditorEnabled.disabled = false;
  elements.clusterEditorDialog.close();
}

export async function submitClusterEditor(): Promise<boolean> {
  const request = clusterRequestFromEditor();
  if (!request.id || !request.name || request.bootstrap_servers.length === 0) {
    elements.clusterEditorError.textContent = "ID, name and at least one bootstrap server are required.";
    return false;
  }
  const clientCertRef = request.tls_enabled ? elements.clusterEditorClientCertRef.value : "";
  const clientKeyRef = request.tls_enabled ? elements.clusterEditorClientKeyRef.value : "";
  if ((clientCertRef === "") !== (clientKeyRef === "")) {
    elements.clusterEditorError.textContent = "Client certificate and private key must be selected together.";
    return false;
  }
  try {
    request.tls_materials = {
      ca_ref: request.tls_enabled ? elements.clusterEditorCARef.value : "",
      client_cert_ref: clientCertRef,
      client_key_ref: clientKeyRef,
    };
    const credentials = saslCredentialsFromEditor(request.sasl_mechanism ?? "");
    if (credentials) request.sasl_credentials = credentials;
    const response = await saveCluster(request, editingClusterID ?? undefined);
    state.selectedClusterID = response.cluster.id;
    editingClusterID = null;
    elements.clusterEditorDialog.close();
    setStatus(`Cluster ${response.cluster.name || response.cluster.id} saved`);
    return true;
  } catch (error) {
    elements.clusterEditorError.textContent = errorMessage(error);
    return false;
  }
}

export function updateTLSMaterialVisibility(): void {
  elements.clusterEditorTLSMaterials.hidden = !elements.clusterEditorTLS.checked;
}

export function updateSASLCredentialVisibility(): void {
  const mechanism = elements.clusterEditorSASL.value;
  elements.clusterEditorSASLCredentials.hidden = mechanism === "";
  elements.clusterEditorUserCredentials.hidden = mechanism === "" || mechanism === "OAUTHBEARER" || mechanism === "GSSAPI";
  elements.clusterEditorOAuthCredentials.hidden = mechanism !== "OAUTHBEARER";
  elements.clusterEditorKerberosCredentials.hidden = mechanism !== "GSSAPI";
  const authType = elements.clusterEditorKerberosAuthType.value;
  elements.clusterEditorKerberosPasswordField.hidden = authType !== "user-password";
  elements.clusterEditorKerberosKeytabField.hidden = authType !== "keytab";
  elements.clusterEditorKerberosCCacheField.hidden = authType !== "ccache";
}

function saslCredentialsFromEditor(mechanism: string): SASLCredentialsRequest | null {
  if (!mechanism) return null;
  const raw = {
    username: elements.clusterEditorUsername.value.trim(),
    password: elements.clusterEditorPassword.value,
    auth_identity: elements.clusterEditorAuthIdentity.value.trim(),
    scram_authz_id: elements.clusterEditorSCRAMAuthzID.value.trim(),
    oauth_token_url: elements.clusterEditorOAuthTokenURL.value.trim(),
    oauth_client_id: elements.clusterEditorOAuthClientID.value.trim(),
    oauth_client_secret: elements.clusterEditorOAuthClientSecret.value,
    oauth_scopes: oauthScopesFromEditor(),
    oauth_extensions: oauthExtensionsFromEditor(),
    kerberos_service: elements.clusterEditorKerberosService.value.trim(),
    kerberos_realm: elements.clusterEditorKerberosRealm.value.trim(),
    kerberos_config_ref: elements.clusterEditorKerberosConfigRef.value,
    kerberos_auth_type: elements.clusterEditorKerberosAuthType.value as SASLCredentialsRequest["kerberos_auth_type"],
    kerberos_keytab_ref: elements.clusterEditorKerberosKeytabRef.value,
    kerberos_ccache_ref: elements.clusterEditorKerberosCCacheRef.value,
  };
  if (mechanism === "GSSAPI") {
    raw.username = elements.clusterEditorKerberosUsername.value.trim();
    raw.password = elements.clusterEditorKerberosPassword.value;
    raw.kerberos_keytab_ref = raw.kerberos_auth_type === "keytab" ? raw.kerberos_keytab_ref : "";
    raw.kerberos_ccache_ref = raw.kerberos_auth_type === "ccache" ? raw.kerberos_ccache_ref : "";
    const settingsUnchanged = editingKerberosSettings !== null && kerberosSettingsEqual(raw, editingKerberosSettings);
    if (editingClusterID && settingsUnchanged && !raw.username && !raw.password) return null;
    if (!raw.username || !raw.kerberos_realm || !raw.kerberos_config_ref) throw new Error("Username, realm and managed Kerberos config are required for GSSAPI.");
    if (raw.kerberos_auth_type === "user-password" && !raw.password) throw new Error("Password is required for GSSAPI user/password authentication.");
    if (raw.kerberos_auth_type === "keytab" && !raw.kerberos_keytab_ref) throw new Error("Select a managed keytab for GSSAPI keytab authentication.");
    if (raw.kerberos_auth_type === "ccache" && !raw.kerberos_ccache_ref) throw new Error("Select a managed credential cache for GSSAPI ccache authentication.");
    return raw;
  }
  const hasValue = raw.username || raw.password || raw.auth_identity || raw.scram_authz_id || raw.oauth_token_url || raw.oauth_client_id || raw.oauth_client_secret || raw.oauth_scopes.length > 0 || Object.keys(raw.oauth_extensions).length > 0;
  if (editingClusterID && !hasValue) return null;
  if (mechanism === "OAUTHBEARER" && (!raw.oauth_token_url || !raw.oauth_client_id || !raw.oauth_client_secret)) throw new Error("Token endpoint, client ID and client secret are required for OAUTHBEARER.");
  if (mechanism !== "OAUTHBEARER" && (!raw.username || !raw.password)) throw new Error(`Username and password are required for ${mechanism}.`);
  return raw;
}

function oauthScopesFromEditor(): string[] {
  const scopes = elements.clusterEditorOAuthScopes.value.split(",").map((value) => value.trim()).filter(Boolean);
  if (new Set(scopes).size !== scopes.length) throw new Error("OAuth scopes must be unique.");
  if (scopes.some((scope) => /\s/.test(scope))) throw new Error("Each OAuth scope must not contain whitespace.");
  return scopes;
}

function oauthExtensionsFromEditor(): Record<string, string> {
  const value = elements.clusterEditorOAuthExtensions.value.trim();
  if (!value) return {};
  const parsed = JSON.parse(value) as unknown;
  if (!parsed || Array.isArray(parsed) || typeof parsed !== "object" || Object.values(parsed).some((item) => typeof item !== "string")) {
    throw new Error("OAuth extensions must be a JSON object with string values.");
  }
  return parsed as Record<string, string>;
}

async function populateConnectionMaterialOptions(): Promise<void> {
  const [certificates, kerberos] = await Promise.all([loadCertificateMaterials(), loadKerberosMaterials()]);
  state.certificateMaterials = certificates.materials ?? [];
  state.kerberosMaterials = kerberos.materials ?? [];
  fillSelect(elements.clusterEditorCARef, "System trust", "ca");
  fillSelect(elements.clusterEditorClientCertRef, "None", "client-cert");
  fillSelect(elements.clusterEditorClientKeyRef, "None", "client-key");
  fillKerberosSelect(elements.clusterEditorKerberosConfigRef, "Select managed config", "config");
  fillKerberosSelect(elements.clusterEditorKerberosKeytabRef, "Select managed keytab", "keytab");
  fillKerberosSelect(elements.clusterEditorKerberosCCacheRef, "Select managed cache", "ccache");
}

function fillKerberosSelect(select: HTMLSelectElement, emptyLabel: string, kind: string): void {
  const current = select.value;
  select.replaceChildren(new Option(emptyLabel, ""));
  for (const material of state.kerberosMaterials.filter((item) => item.kind === kind)) select.add(new Option(material.id, material.id));
  select.value = current;
}

function applyKerberosSettings(settings: ClusterKerberosSettingsResponse): void {
  editingKerberosSettings = settings;
  elements.clusterEditorKerberosService.value = settings.kerberos_service || "kafka";
  elements.clusterEditorKerberosRealm.value = settings.kerberos_realm;
  elements.clusterEditorKerberosConfigRef.value = settings.kerberos_config_ref;
  elements.clusterEditorKerberosAuthType.value = settings.kerberos_auth_type || "user-password";
  elements.clusterEditorKerberosKeytabRef.value = settings.kerberos_keytab_ref;
  elements.clusterEditorKerberosCCacheRef.value = settings.kerberos_ccache_ref;
}

function kerberosSettingsEqual(credentials: SASLCredentialsRequest, settings: ClusterKerberosSettingsResponse): boolean {
  return credentials.kerberos_service === (settings.kerberos_service || "kafka")
    && credentials.kerberos_realm === settings.kerberos_realm
    && credentials.kerberos_config_ref === settings.kerberos_config_ref
    && credentials.kerberos_auth_type === (settings.kerberos_auth_type || "user-password")
    && credentials.kerberos_keytab_ref === settings.kerberos_keytab_ref
    && credentials.kerberos_ccache_ref === settings.kerberos_ccache_ref;
}

function fillSelect(select: HTMLSelectElement, emptyLabel: string, kind: string): void {
  const current = select.value;
  select.replaceChildren(new Option(emptyLabel, ""));
  for (const material of state.certificateMaterials.filter((item) => item.kind === kind)) select.add(new Option(material.id, material.id));
  select.value = current;
}

export async function deleteSelectedCluster(): Promise<boolean> {
  const cluster = selectedCluster();
  if (!cluster) {
    return false;
  }
  if (cluster.active) {
    setStatus("Select another cluster before deleting the cluster used by this session");
    return false;
  }
  const confirmed = await confirmDangerAction({
    title: "Delete cluster",
    message: `Delete ${cluster.name || cluster.id}? Stored secret material is not exported by this operation.`,
    confirmLabel: "Delete",
  });
  if (!confirmed) {
    return false;
  }
  try {
    await deleteCluster(cluster.id);
    state.selectedClusterID = null;
    setStatus(`Cluster ${cluster.name || cluster.id} deleted`);
    return true;
  } catch (error) {
    setStatus(errorMessage(error));
    return false;
  }
}

function clusterRequestFromEditor(): ClusterRequest {
  return {
    id: elements.clusterEditorID.value.trim(),
    name: elements.clusterEditorName.value.trim(),
    bootstrap_servers: splitBootstrapServers(elements.clusterEditorBootstrap.value),
    tls_enabled: elements.clusterEditorTLS.checked,
    tls_server_name: elements.clusterEditorTLS.checked ? elements.clusterEditorTLSServerName.value.trim() : "",
    tls_min_version: elements.clusterEditorTLS.checked ? elements.clusterEditorTLSMinVersion.value : "",
    sasl_mechanism: elements.clusterEditorSASL.value.trim(),
    kafka_version: elements.clusterEditorKafkaVersion.value.trim(),
    client_id: elements.clusterEditorClientID.value.trim(),
    rack_id: elements.clusterEditorRackID.value.trim(),
    metadata_refresh_ms: numericPolicyValue(elements.clusterEditorMetadataRefresh),
    metadata_retry_max: numericPolicyValue(elements.clusterEditorMetadataRetries),
    metadata_backoff_ms: numericPolicyValue(elements.clusterEditorMetadataBackoff),
    dial_timeout_ms: numericPolicyValue(elements.clusterEditorDialTimeout),
    read_timeout_ms: numericPolicyValue(elements.clusterEditorReadTimeout),
    write_timeout_ms: numericPolicyValue(elements.clusterEditorWriteTimeout),
    produce_required_acks: elements.clusterEditorProduceAcks.value,
    produce_idempotence: elements.clusterEditorProduceIdempotence.value,
    produce_retry_max: numericPolicyValue(elements.clusterEditorProduceRetries),
    produce_retry_backoff_ms: numericPolicyValue(elements.clusterEditorProduceBackoff),
    produce_compression: elements.clusterEditorProduceCompression.value,
    produce_partitioner: elements.clusterEditorProducePartitioner.value,
    produce_max_record_bytes: numericPolicyValue(elements.clusterEditorProduceRecordBytes),
    produce_max_request_bytes: numericPolicyValue(elements.clusterEditorProduceRequestBytes),
    description: elements.clusterEditorDescription.value.trim(),
    readonly: elements.clusterEditorReadOnly.checked,
    enabled: elements.clusterEditorEnabled.checked,
  };
}

function populateKafkaVersionOptions(selected: string): void {
  elements.clusterEditorKafkaVersion.replaceChildren();
  const prompt = new Option("Select Kafka version", "", true, selected === "");
  prompt.disabled = true;
  elements.clusterEditorKafkaVersion.add(prompt);
  for (const version of state.supportedKafkaVersions) {
    elements.clusterEditorKafkaVersion.add(new Option(version, version, false, version === selected));
  }
}

function numericPolicyValue(input: HTMLInputElement): number { const value = Number.parseInt(input.value, 10); return Number.isFinite(value) && value >= 0 ? value : 0; }
function optionalNumber(value: number | undefined): string { return value && value > 0 ? String(value) : ""; }

function splitBootstrapServers(value: string): string[] {
  return value.split(/[\n,]/).map((item) => item.trim()).filter(Boolean);
}

function selectedCluster(): ClusterRow | null {
  return state.clusters.find((cluster) => cluster.id === state.selectedClusterID) ?? null;
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
