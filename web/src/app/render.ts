import { canAccessScreen, firstAccessibleScreen } from "./access";
import { connectionMessage, technicalConnectionError } from "./cluster-connection";
import { renderACLs } from "./acls-render";
import { renderAuditLog } from "./audit-render";
import { renderClusters } from "./clusters-render";
import { renderBrokers } from "./brokers-render";
import { renderCertificates } from "./certificates-render";
import { renderConsumerGroups } from "./consumer-groups-render";
import { renderKerberosMaterials } from "./kerberos-materials-render";
import { elements } from "./dom";
import { dispatchScreenChanged } from "./events";
import { renderUsersSection } from "./users-section-render";
import { renderKSQLDB } from "./ksqldb-render";
import { renderKafkaConnect, renderKafkaConnectDetails } from "./kafka-connect-render";
import { renderMessages } from "./messages-render";
import { renderQuotas } from "./quotas-render";
import { renderReassignments } from "./reassignments-render";
import { renderClusterFeatureLevels } from "./cluster-features-render";
import { renderOperations } from "./operations-render";
import { renderSCRAM } from "./scram-render";
import { renderSchemaRegistry } from "./schema-render";
import { renderSettings } from "./settings-render";
import { renderTopics } from "./topics-render";
import { renderTopicWorkspace } from "./topic-workspace-render";
import { navigateToScreen } from "./routing";
import { screenMeta } from "./screen-meta";
import { renderScreenActions } from "./screen-actions";
import { closeShellPanels } from "./shell";
import { type ScreenKey, state } from "./state";
import { renderSortableTableHeader } from "./table-view";
import { escapeHTML } from "./utils";
import { visualRefreshSuppressed } from "./visual-refresh";
import { clearNavigation, renderNavigation, screenFromNavigationKey } from "./navigation-render";

export function render(): void {
  if (visualRefreshSuppressed()) return;
  if (!state.data) {
    renderIdentity();
    clearNavigation();
    return;
  }
  ensureAccessibleScreen();
  renderScreenHeader();
  renderIdentity();
  renderNavigation(state.data.navigation ?? [], handleNavigationSelection);
  renderContext();
  renderActionBar();
  renderMetrics();
  renderResourceTable();
  renderServerTime();
}

export function renderResourceTable(force = false): void {
  if (!force && visualRefreshSuppressed()) return;
  // User details add a summary card outside detailsList. It must not survive a
  // route change and appear as Kafka/SCRAM/Schema data on another screen.
  elements.detailsList.parentElement?.querySelector(".selected-user-summary")?.remove();
  elements.detailsActions.replaceChildren();
  renderScreenActions();
  if (state.activeScreen === "brokers") {
    hideResourceSelector();
    renderBrokers(renderTableHeader, appendDetail);
    return;
  }
  if (state.activeScreen === "consumer-groups") {
    hideResourceSelector();
    renderConsumerGroups(renderTableHeader, appendDetail);
    return;
  }
  if (state.activeScreen === "messages") {
    renderMessages(renderTableHeader, appendDetail);
    return;
  }
  if (state.activeScreen === "audit") {
    hideResourceSelector();
    renderAuditLog(renderTableHeader, appendDetail);
    return;
  }
  if (state.activeScreen === "schema-registry") {
    hideResourceSelector();
    renderSchemaRegistry(renderTableHeader, appendDetail);
    return;
  }
  if (state.activeScreen === "ksql") {
    hideResourceSelector();
    renderKSQLDB(renderTableHeader, appendDetail);
    return;
  }
  if (state.activeScreen === "kafka-connect") {
    hideResourceSelector();
    renderKafkaConnect(renderTableHeader, appendDetail);
    return;
  }
  if (state.activeScreen === "acls") {
    hideResourceSelector();
    renderACLs(renderTableHeader, appendDetail);
    return;
  }
  if (state.activeScreen === "quotas") {
    hideResourceSelector();
    renderQuotas(renderTableHeader, appendDetail);
    return;
  }
  if (state.activeScreen === "scram") {
    hideResourceSelector();
    renderSCRAM(renderTableHeader, appendDetail);
    return;
  }
  if (state.activeScreen === "reassignments") {
    hideResourceSelector();
    renderReassignments(renderTableHeader, appendDetail);
    return;
  }
  if (state.activeScreen === "features") {
    hideResourceSelector();
    renderClusterFeatureLevels(renderTableHeader, appendDetail);
    return;
  }
  if (state.activeScreen === "operations") {
    hideResourceSelector();
    renderOperations(renderTableHeader, appendDetail);
    return;
  }
  if (state.activeScreen === "clusters") {
    hideResourceSelector();
    renderClusters(renderTableHeader, appendDetail);
    return;
  }
  if (state.activeScreen === "certificates") {
    hideResourceSelector();
    if (state.connectionMaterialMode === "kerberos") renderKerberosMaterials(renderTableHeader, appendDetail);
    else renderCertificates(renderTableHeader, appendDetail);
    return;
  }
  if (state.activeScreen === "users") {
    hideResourceSelector();
    renderUsersSection(renderTableHeader, appendDetail);
    return;
  }
  if (state.activeScreen === "settings") {
    hideResourceSelector();
    renderSettings(renderTableHeader, appendDetail);
    return;
  }
  if (state.activeScreen === "topics") {
    renderTopicWorkspace(renderTableHeader, appendDetail, () => {
      hideResourceSelector();
      renderTopics(renderTableHeader, appendDetail);
    });
    return;
  }
  hideResourceSelector();
  renderTopics(renderTableHeader, appendDetail);
}

export function renderBackgroundData(): void {
  if (visualRefreshSuppressed()) return;
  updateMetricValues();
	if (state.activeScreen === "consumer-groups") {
		renderScreenActions();
		renderConsumerGroups(renderTableHeader, appendDetail);
		return;
	}
  renderResourceTable();
}

export function renderResourceDetails(): void {
  if (visualRefreshSuppressed()) return;
  elements.detailsActions.replaceChildren();
  if (state.activeScreen === "kafka-connect") renderKafkaConnectDetails(appendDetail);
}

export function setStatus(message: string): void {
  if (visualRefreshSuppressed()) return;
  elements.statusText.textContent = message;
}

export function renderWatcherStatus(): void {
  renderServerTime();
}

function handleNavigationSelection(screen: ScreenKey | null, label: string): void {
  if (!screen) return setStatus(`${label} screen API is planned`);
  state.activeScreen = screen;
  navigateToScreen(screen);
  state.filter = "";
  elements.topicFilter.value = "";
  closeShellPanels();
  render();
  dispatchScreenChanged();
}

function renderActionBar(): void {
  renderScreenActions();
}

function renderIdentity(): void {
  const root = state.rootSession;
  const oidc = state.oidcSession;
  elements.rootLoginButton.hidden = true;
  elements.rootRotateButton.hidden = true;
  elements.rootLogoutButton.hidden = true;
  elements.oidcLoginButton.hidden = true;
  elements.oidcLogoutButton.hidden = true;

  if (root?.authenticated && root.principal) {
    elements.identityName.textContent = root.principal.id || "root";
    elements.identitySource.textContent = `${root.principal.source} | ${root.group?.name || root.group?.id || "root"}`;
    elements.rootLogoutButton.hidden = false;
    elements.rootRotateButton.hidden = !root.rotation_available;
    elements.rootLogoutButton.disabled = state.rootSessionState === "loading";
    return;
  }

  if (oidc?.authenticated && oidc.principal) {
    elements.identityName.textContent = oidc.username || oidc.principal.id;
    elements.identitySource.textContent = oidc.assigned ? `Keycloak | ${oidc.group?.name || oidc.group?.id || "assigned"}` : "Keycloak | assignment required";
    elements.oidcLogoutButton.hidden = false;
    elements.oidcLogoutButton.disabled = state.oidcSessionState === "loading";
    if (root?.available) {
      elements.rootLoginButton.hidden = false;
    }
    return;
  }

  if (root?.available || oidc?.available) {
    elements.identityName.textContent = "Login required";
    elements.identitySource.textContent = "Kafka Menu";
    elements.rootLoginButton.hidden = !root?.available;
    elements.oidcLoginButton.hidden = !oidc?.available;
    return;
  }

  elements.identityName.textContent = "local-admin";
  elements.identitySource.textContent = state.rootSessionState === "error" || state.oidcSessionState === "error" ? "session unavailable" : "development mode";
}

function ensureAccessibleScreen(): void {
  if (canAccessScreen(state.activeScreen)) {
    return;
  }
  state.activeScreen = firstAccessibleScreen(state.data?.navigation ?? [], screenFromNavigationKey);
}

function renderScreenHeader(): void {
  const title = document.querySelector("#screen-title");
  const description = document.querySelector("#screen-description");
  if (!title || !description) {
    return;
  }
	const meta = screenMeta(state.activeScreen);
	title.textContent = meta.title;
	description.textContent = meta.description;
	elements.topicFilter.placeholder = state.activeScreen === "topics" && state.topicWorkspaceView === "messages" ? "Filter messages" : meta.filter;
	elements.topicFilter.setAttribute("aria-label", elements.topicFilter.placeholder);
	elements.detailsTitle.textContent = meta.details;
}

function renderContext(): void {
  if (!state.data) {
    return;
  }
  const cluster = state.data.active_cluster;
  const capabilities = state.data.capabilities;
	elements.contextCluster.textContent = cluster.name;
	elements.contextBootstrap.textContent = cluster.bootstrap;
	elements.contextBootstrap.title = cluster.bootstrap;
	const connection = state.clusterConnections[cluster.id];
	const bootstrapError = state.data.error_message ?? "";
	if (connection?.state === "loading") {
		elements.contextConnection.textContent = "Checking";
		elements.contextConnection.className = "status-badge warning";
		elements.contextConnection.title = "Checking Kafka cluster connectivity";
	} else if (connection?.state === "ready") {
		elements.contextConnection.textContent = "Online";
		elements.contextConnection.className = "status-badge success";
		elements.contextConnection.title = "Kafka cluster connection is available";
	} else if (connection?.state === "error" || bootstrapError) {
		const error = connection?.error || bootstrapError;
		elements.contextConnection.textContent = "Offline";
		elements.contextConnection.className = "status-badge danger";
		elements.contextConnection.title = `${connectionMessage(error)} ${technicalConnectionError(error)}`;
	} else {
		elements.contextConnection.textContent = "Checking";
		elements.contextConnection.className = "status-badge warning";
		elements.contextConnection.title = "Waiting for the active Kafka cluster connectivity check";
	}
	elements.contextReadonly.textContent = cluster.readonly ? "Read only" : "Writable";
	elements.contextReadonly.className = `status-badge ${cluster.readonly ? "warning" : "success"}`;
	elements.contextWrite.textContent = capabilities.can_write ? "Write allowed" : "Write denied";
	elements.contextWrite.title = capabilities.can_write ? "Write capability available" : capabilities.write_reason;
	elements.contextWrite.className = `status-badge ${capabilities.can_write ? "success" : "neutral"}`;
}

function renderMetrics(): void {
	elements.metrics.hidden = state.activeScreen !== "overview";
  elements.metrics.replaceChildren();
	if (elements.metrics.hidden) {
		return;
	}
  for (const metric of state.data?.metrics ?? []) {
    const node = document.createElement("article");
    node.className = "metric";
    node.innerHTML = `
      <div class="metric-label">${escapeHTML(metric.label)}</div>
      <div class="metric-value">${escapeHTML(metric.value)}</div>
      <div class="metric-detail">${escapeHTML(metric.detail)}</div>
    `;
    elements.metrics.append(node);
  }
}

function updateMetricValues(): void {
  if (state.activeScreen !== "overview") return;
  const metrics = state.data?.metrics ?? [];
  const nodes = [...elements.metrics.querySelectorAll<HTMLElement>(".metric")];
  if (nodes.length !== metrics.length || nodes.some((node, index) => node.querySelector(".metric-label")?.textContent !== metrics[index]?.label)) {
    renderMetrics(); return;
  }
  nodes.forEach((node, index) => {
    const metric = metrics[index]; if (!metric) return;
    const value = node.querySelector<HTMLElement>(".metric-value");
    const detail = node.querySelector<HTMLElement>(".metric-detail");
    if (value && value.textContent !== metric.value) value.textContent = metric.value;
    if (detail && detail.textContent !== metric.detail) detail.textContent = metric.detail;
  });
}

function appendDetail(label: string, value: string): void {
  const key = document.createElement("dt");
  key.textContent = label;
  const val = document.createElement("dd");
  val.textContent = value;
  elements.detailsList.append(key, val);
}

export function hideResourceSelector(): void {
  elements.resourceSelect.hidden = true;
  elements.messageKeyModeControl.hidden = true;
  elements.messageValueModeControl.hidden = true;
  elements.messageReadControls.hidden = true;
  elements.resourceSelect.replaceChildren();
}

function renderTableHeader(labels: string[], sortableColumns?: ReadonlySet<number>): void {
  renderSortableTableHeader(labels, sortableColumns);
}

function renderServerTime(): void {
  const parts: string[] = [];
  if (state.data?.server_time) {
    parts.push(`Server: ${new Date(state.data.server_time).toLocaleString()}`);
  }
  const watch = state.metadataWatch;
  if (watch.state !== "idle") {
    const label = watch.state === "live" && watch.lastUpdate ? `live ${watch.lastUpdate.toLocaleTimeString()}` : watch.state;
    parts.push(`Metadata: ${label}`);
  }
  if (watch.errorMessage) {
    parts.push(watch.errorMessage);
  }
  const auditWatch = state.auditWatch;
  if (auditWatch.state !== "idle") {
    const label =
      auditWatch.state === "live" && auditWatch.lastUpdate ? `live ${auditWatch.lastUpdate.toLocaleTimeString()}` : auditWatch.state;
    parts.push(`Audit: ${label}`);
  }
  if (auditWatch.errorMessage) {
    parts.push(auditWatch.errorMessage);
  }
  elements.serverTime.textContent = parts.join(" | ");
}
