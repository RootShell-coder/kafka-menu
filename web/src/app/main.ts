import "../styles/styles.css";

import { loadBootstrap, loadBrokerFeatures, loadBrokers, loadConsumerGroups, loadEffectiveAccess, loadOverview, loadTopics, triggerBrokerRefresh } from "../api/client";
import type { BrokersResponse } from "../api/types";
import { refreshACLs, resetACLs } from "./acls";
import { startAuditWatch, stopAuditWatch } from "./audit-watch";
import { resetAudit } from "./audit-state";
import { refreshAudit } from "./audit";
import { refreshRootSession } from "./auth";
import { refreshActiveClusterConnection, refreshClusters, resetClusters } from "./clusters";
import { refreshCertificates } from "./certificates";
import { refreshKerberosMaterials } from "./kerberos-materials";
import { refreshBrokerConfigs, refreshBrokerStorage } from "./brokers-load";
import { elements } from "./dom";
import { formatError } from "./errors";
import { refreshGroups, resetGroups } from "./groups";
import { resetResourceSnapshots } from "./session-resource-cache";
import { refreshKSQLDB, resetKSQLDB } from "./ksqldb";
import { refreshKafkaConnect, resetKafkaConnect } from "./kafka-connect";
import { startMetadataWatch, stopMetadataWatch } from "./metadata-watch";
import { refreshOIDCSession } from "./oidc-auth";
import { render, renderBackgroundData, renderResourceTable, setStatus } from "./render";
import { screenFromLocation } from "./routing";
import { refreshQuotas, resetQuotas } from "./quotas";
import { refreshOperations, resetOperations } from "./operations";
import { startOperationWatch, stopOperationWatch } from "./operations-watch";
import { refreshReassignments, resetReassignments } from "./reassignments";
import { refreshClusterFeatureLevels, resetClusterFeatureLevels } from "./cluster-features";
import { refreshSchemaRegistry, resetSchemaRegistry } from "./schema-registry";
import { cancelScreenRequests } from "./request-lifecycle";
import { refreshSCRAM, resetSCRAM } from "./scram";
import { refreshSettings, resetSettings } from "./settings";
import { state } from "./state";
import { refreshMessagesScreen } from "./messages-screen-load";
import { refreshGroupOffsets, refreshTopicDetail, resetGroupOffsets, resetMessages, resetTopicDetail } from "./resource-details";
import { visualRefreshSuppressed } from "./visual-refresh";
import { applyConsumerGroupSnapshot } from "./consumer-group-snapshot";
import { refreshTopicWorkspaceSubresource } from "./topic-workspace-load";
import { configureServerTable, serverTableRequest } from "./table-view";
import { escapeHTML } from "./utils";
import { bindClientApplication } from "./application-bootstrap";

state.activeScreen = screenFromLocation() ?? state.activeScreen;
let brokerRefreshSequence = 0;
bindClientApplication(refreshShell, refreshActiveScreen, renderBackgroundData);

void refreshShell();

async function refreshShell(): Promise<void> {
  state.shellAbort?.abort();
  const shellAbort = new AbortController();
  state.shellAbort = shellAbort;
  cancelScreenRequests();
  resetResourceSnapshots();
  setStatus("Loading");
  state.effectiveAccess = null;
  state.resourceAbort?.abort();
  stopMetadataWatch();
  stopAuditWatch();
  stopOperationWatch();

  try {
    await Promise.all([refreshRootSession(shellAbort.signal), refreshOIDCSession(shellAbort.signal)]);
    if (shellAbort.signal.aborted) return;
    const authenticationConfigured = Boolean(state.rootSession?.available || state.oidcSession?.available);
    const accessReady = Boolean(state.rootSession?.authenticated || (state.oidcSession?.authenticated && state.oidcSession.assigned));
    if (authenticationConfigured && !accessReady) {
      state.data = null;
      setStatus(state.oidcSession?.authenticated ? "Kafka Menu group assignment required" : "Login required");
      render();
      return;
    }
    const previousData = state.data;
    const [bootstrap, effectiveAccess] = await Promise.all([loadBootstrap(shellAbort.signal), loadEffectiveAccess(shellAbort.signal)]);
    if (shellAbort.signal.aborted) return;
    if (
      previousData?.active_cluster?.id
      && previousData.active_cluster.id === bootstrap.active_cluster?.id
      && (bootstrap.brokers?.length ?? 0) === 0
      && (previousData.brokers?.length ?? 0) > 0
    ) {
      bootstrap.brokers = previousData.brokers;
      bootstrap.controller_id = previousData.controller_id;
    }
    state.data = bootstrap;
    state.selectedTopic = bootstrap.topics?.[0]?.name ?? null;
    resetTopicDetail();
    state.selectedBroker = bootstrap.brokers?.[0]?.id ?? null;
    state.selectedGroup = null;
    resetGroupOffsets();
    resetMessages();
    state.selectedMessageTopic = state.selectedTopic;
    resetAudit();
    resetSchemaRegistry();
    resetKSQLDB();
    resetKafkaConnect();
    resetACLs();
    resetQuotas();
    resetSCRAM();
    resetReassignments();
    resetClusterFeatureLevels();
    resetOperations();
    resetClusters();
    resetGroups();
    state.effectiveAccess = effectiveAccess;
    resetSettings();
    render();
    startMetadataWatch();
    startAuditWatch();
    startOperationWatch();
    const activeScreenRefresh = refreshActiveScreen();
    void refreshActiveClusterConnection();
    await activeScreenRefresh;
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") return;
    const message = formatError(error);
    setStatus(message);
    elements.topicsBody.innerHTML = `<tr><td colspan="6" class="empty-cell">${escapeHTML(message)}</td></tr>`;
  } finally {
    if (state.shellAbort === shellAbort) state.shellAbort = null;
  }
}

async function refreshResources(): Promise<void> {
  if (!state.data) {
    return;
  }
	const requestedScreen = state.activeScreen;

  state.resourceAbort?.abort();
  const abort = new AbortController();
  state.resourceAbort = abort;
  setStatus("Loading metadata");

  try {
    let errorMessage = "";
    if (requestedScreen === "overview") {
			const page = serverTableRequest(requestedScreen);
      const [overview, topics] = await Promise.all([loadOverview(abort.signal), loadTopics({ ...page, filter: state.filter }, abort.signal)]);
      if (abort.signal.aborted || !state.data || state.activeScreen !== requestedScreen) return;
      state.data.metrics = overview.metrics ?? state.data.metrics ?? [];
      state.data.active_cluster = overview.active_cluster ?? state.data.active_cluster;
      state.data.capabilities = overview.capabilities ?? state.data.capabilities;
      state.data.topics = topics.topics ?? [];
      if (!state.data.topics.some((topic) => topic.name === state.selectedTopic)) state.selectedTopic = state.data.topics[0]?.name ?? null;
			configureServerTable(topics.total ?? 0, topics.next_page_token ?? "", ["name", "partitions", "replication", "internal", "cleanup", "retention"], () => void refreshResources(), undefined, requestedScreen);
      state.selectedMessageTopic = state.selectedTopic;
      errorMessage = overview.error_message || topics.error_message || "";
    } else if (requestedScreen === "topics") {
			const page = serverTableRequest(requestedScreen);
      const [topics, features] = await Promise.all([loadTopics({ ...page, filter: state.filter }, abort.signal), loadBrokerFeatures(abort.signal)]);
      if (abort.signal.aborted || !state.data || state.activeScreen !== requestedScreen) return;
      state.data.topics = topics.topics ?? [];
      if (!state.data.topics.some((topic) => topic.name === state.selectedTopic)) state.selectedTopic = state.data.topics[0]?.name ?? null;
      state.selectedMessageTopic = state.selectedTopic;
      state.clusterFeatures = features.features ?? [];
			configureServerTable(topics.total ?? 0, topics.next_page_token ?? "", ["name", "partitions", "replication", "internal", "cleanup", "retention"], () => void refreshResources(), undefined, requestedScreen);
      errorMessage = topics.error_message || features.error_message || "";
    } else if (requestedScreen === "brokers") {
      const brokers = await loadBrokers(abort.signal);
      if (abort.signal.aborted || !state.data) return;
		applyBrokerSnapshot(brokers);
		errorMessage = brokers.error_message || "";
		render();
		void refreshBrokerDiagnosticsAfterLoad(abort, ++brokerRefreshSequence);
		try {
			const features = await loadBrokerFeatures(abort.signal);
			if (abort.signal.aborted || !state.data) return;
			state.clusterFeatures = features.features ?? [];
			state.brokerAPIVersions = features.api_versions ?? [];
			errorMessage ||= features.error_message || "";
		} catch (featureError) {
			if (featureError instanceof DOMException && featureError.name === "AbortError") return;
			errorMessage ||= formatError(featureError);
		}
    } else if (requestedScreen === "consumer-groups") {
			const page = serverTableRequest(requestedScreen);
      const [groups, features] = await Promise.all([loadConsumerGroups({ ...page, filter: state.filter }, abort.signal), loadBrokerFeatures(abort.signal)]);
      if (abort.signal.aborted || !state.data || state.activeScreen !== requestedScreen) return;
		applyConsumerGroupSnapshot(groups.groups ?? []);
		state.consumerGroupLagError = groups.lag_error ?? "";
      state.clusterFeatures = features.features ?? [];
			configureServerTable(groups.total ?? 0, groups.next_page_token ?? "", ["group", "state", "protocol", "protocol", "members", ""], () => void refreshResources(), undefined, requestedScreen);
      errorMessage = groups.error_message || features.error_message || "";
    }

    state.data.error_message = errorMessage;

    render();
    setStatus(errorMessage || "Ready");
    if (!visualRefreshSuppressed() && (requestedScreen === "overview" || requestedScreen === "topics") && state.selectedTopic) {
      void refreshTopicDetail(state.selectedTopic);
    }
    if (!visualRefreshSuppressed() && state.activeScreen === "consumer-groups" && state.selectedGroup) {
		state.groupOffsetsTokens = [];
      void refreshGroupOffsets(state.selectedGroup);
    }
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") {
      return;
    }
    const message = formatError(error);
    setStatus(message);
    if (state.data) {
      state.data.error_message = message;
    }
    renderResourceTable();
  } finally {
    if (state.resourceAbort === abort) {
      state.resourceAbort = null;
    }
  }
}

function applyBrokerSnapshot(response: BrokersResponse): void {
	if (!state.data) return;
	const nextBrokers = response.brokers ?? [];
	if (nextBrokers.length > 0 || !response.error_message) {
		state.data.brokers = nextBrokers;
	}
	state.brokerMetricsError = response.metrics_error ?? "";
	if (nextBrokers.length > 0) {
		state.data.controller_id = response.controller_id;
	}
	const currentBrokers = state.data.brokers ?? [];
	if (!currentBrokers.some((broker) => broker.id === state.selectedBroker)) {
		state.selectedBroker = currentBrokers[0]?.id ?? null;
	}
}

async function refreshBrokerDiagnosticsAfterLoad(abort: AbortController, sequence: number): Promise<void> {
	try {
		await triggerBrokerRefresh();
		for (let attempt = 0; attempt < 2; attempt += 1) {
			await new Promise((resolve) => window.setTimeout(resolve, 6500));
			if (sequence !== brokerRefreshSequence || abort.signal.aborted || state.activeScreen !== "brokers" || !state.data) return;
			const refreshed = await loadBrokers(abort.signal);
			if (sequence !== brokerRefreshSequence || abort.signal.aborted || state.activeScreen !== "brokers" || !state.data) return;
			applyBrokerSnapshot(refreshed);
			render();
			const metricsPending = (state.data.brokers ?? []).some((broker) => broker.connected && !broker.status_stale && !broker.metrics_available);
			if (!metricsPending) return;
		}
	} catch {
		// The persisted snapshot remains authoritative when an auxiliary refresh fails.
	}
}

async function refreshActiveScreen(): Promise<void> {
  switch (state.activeScreen) {
    case "overview":
    case "consumer-groups":
      await refreshResources();
      return;
    case "topics":
      if (!await refreshTopicWorkspaceSubresource()) await refreshResources();
      return;
    case "brokers":
      if (state.brokerView === "storage") await refreshBrokerStorage();
      else if (state.brokerView === "configs") await refreshBrokerConfigs();
      else await refreshResources();
      return;
    case "messages":
      await refreshMessagesScreen();
      render();
      return;
    case "audit":
      await refreshAudit();
      return;
    case "schema-registry":
      await refreshSchemaRegistry();
      return;
    case "ksql":
      await refreshKSQLDB();
      return;
    case "kafka-connect":
      await refreshKafkaConnect();
      return;
    case "acls":
      try {
        const features = await loadBrokerFeatures();
        state.clusterFeatures = features.features ?? [];
      } catch {
        state.clusterFeatures = [];
      }
      await refreshACLs();
      render();
      return;
    case "quotas":
      try {
        const features = await loadBrokerFeatures();
        state.clusterFeatures = features.features ?? [];
      } catch {
        state.clusterFeatures = [];
      }
      await refreshQuotas();
      render();
      return;
    case "scram":
      try {
        const features = await loadBrokerFeatures();
        state.clusterFeatures = features.features ?? [];
      } catch {
        state.clusterFeatures = [];
      }
      await refreshSCRAM();
      render();
      return;
    case "reassignments":
      try {
        const features = await loadBrokerFeatures();
        state.clusterFeatures = features.features ?? [];
      } catch {
        state.clusterFeatures = [];
      }
      await refreshReassignments();
      render();
      return;
    case "features":
      try { const features=await loadBrokerFeatures(); state.clusterFeatures=features.features??[]; } catch { state.clusterFeatures=[]; }
      await refreshClusterFeatureLevels();
      render();
      return;
    case "operations":
      await refreshOperations();
      return;
    case "clusters":
      await refreshClusters();
      return;
    case "certificates":
      if (state.connectionMaterialMode === "kerberos") await refreshKerberosMaterials();
      else await refreshCertificates();
      return;
    case "groups":
      await refreshGroups();
      return;
    case "users":
      await refreshGroups();
      return;
    case "roles":
      await refreshGroups();
      return;
    case "settings":
      await refreshSettings();
  }
}
