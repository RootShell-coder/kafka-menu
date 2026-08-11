import { hasCapability } from "./access";
import { elements } from "./dom";
import {
	dispatchClusterSelectSession,
  dispatchClusterCreate,
  dispatchClusterDelete,
  dispatchClusterEdit,
  dispatchClusterExport,
  dispatchClusterImport,
  dispatchCertificateAdd,
  dispatchCertificateReplace,
  dispatchCertificateDelete,
	dispatchConnectionMaterialMode,
	dispatchKerberosMaterialAdd,
	dispatchKerberosMaterialReplace,
	dispatchKerberosMaterialDelete,
	dispatchBrokerTopologyView,
	dispatchBrokerStorageView,
	dispatchBrokerConfigsView,
	dispatchBrokerConfigEdit,
	dispatchMessageProduce,
	dispatchMessageDeleteRecords,
	dispatchTopicCreate,
	dispatchTopicPartitions,
	dispatchTopicConfigs,
	dispatchTopicDelete,
	dispatchTopicWorkspaceView,
	dispatchACLCreate,
	dispatchACLDelete,
	dispatchACLImport,
	dispatchACLExport,
	dispatchQuotaCreate,
	dispatchQuotaEdit,
	dispatchQuotaDelete,
	dispatchQuotaImport,
	dispatchQuotaExport,
	dispatchSCRAMCreate,
	dispatchSCRAMEdit,
	dispatchSCRAMDelete,
	dispatchReassignmentPlan,
	dispatchReassignmentCancel,
	dispatchPreferredLeader,
	dispatchUncleanLeader,
	dispatchClusterFeatureUpdate,
	dispatchKSQLEndpointSelect,
	dispatchKafkaConnectEndpointSelect,
	dispatchConsumerOffsetReset,
	dispatchConsumerOffsetDelete,
	dispatchConsumerMembersRemove,
	dispatchKafkaConsumerGroupDelete,
	dispatchAuditFilters,
} from "./events";
import { screenMeta } from "./screen-meta";
import { state } from "./state";
import { openKafkaConnectEditor } from "./kafka-connect-edit";
import { openKafkaConnectOffsetsDialog } from "./kafka-connect-offsets-dialog";
import { kafkaConnectView, showKafkaConnectView } from "./kafka-connect";
import { openKafkaConnectPluginUploadDialog } from "./kafka-connect-plugin-install-dialog";
import { openKSQLDBEditor } from "./ksqldb-editor";
import { openMessageMaskingDialog } from "./message-masking-dialog";
import { openPlatformEndpointManager } from "./platform-endpoint-manager";
import { openSchemaEditor } from "./schema-editor";
import { openSchemaCompatibilityDialog, openSchemaDeleteDialog } from "./schema-management-dialog";
import { appendConnectorContextActions, appendConsumerGroupTopicSelector, appendKSQLContextActions, appendSchemaContextActions, appendTopicContextActions } from "./context-navigation-actions";

export function renderScreenActions(): void {
  elements.screenActions.replaceChildren();
  const title = screenMeta(state.activeScreen).title;
  elements.refreshButton.title = `Refresh ${title}`;
  elements.refreshButton.setAttribute("aria-label", `Refresh ${title}`);

	if (state.activeScreen === "brokers") {
		if (state.brokerView !== "topology") appendAction("Topology", dispatchBrokerTopologyView);
		if (state.brokerView !== "storage") appendAction("Storage", dispatchBrokerStorageView, "", state.selectedBroker === null);
		if (state.brokerView !== "configs") appendAction("Configs", dispatchBrokerConfigsView, "", state.selectedBroker === null);
		if (state.brokerView === "configs") {
			const config = state.brokerConfigs.find((item) => item.name === state.selectedBrokerConfigName && item.broker_id === state.selectedBroker);
			const featureSupported = state.clusterFeatures.find((item) => item.name === "broker.alter_config")?.supported ?? false;
			appendAction("Edit", dispatchBrokerConfigEdit, "primary", !config || config.readonly || config.sensitive || !hasCapability("broker.alter_config") || Boolean(state.data?.active_cluster.readonly) || !featureSupported);
		}
		return;
	}

	if (state.activeScreen === "audit") {
		const active = Object.values(state.auditFilters).some((value) => value !== "" && value !== "all");
		appendAction("Audit filters", dispatchAuditFilters, active ? "primary" : "");
		return;
	}

	if (state.activeScreen === "settings") {
		appendAction("Message masking", () => void openMessageMaskingDialog(), "primary", !hasCapability("message.masking.manage"));
		return;
	}

	if (state.activeScreen === "ksql") {
		appendKSQLEndpointSelector();
		appendAction("SQL editor", openKSQLDBEditor, "primary");
		appendKSQLContextActions(appendAction);
		return;
	}

	if (state.activeScreen === "schema-registry") {
		const readonly = Boolean(state.data?.active_cluster.readonly);
		const createDisabled = readonly || !hasCapability("schema_registry.create");
		const subjectSelected = Boolean(state.selectedSchemaSubject);
		appendAction("Register schema", () => openSchemaEditor("new"), "primary", createDisabled);
		appendAction("New version", () => openSchemaEditor("version"), "", createDisabled || !subjectSelected);
		appendAction("Clone to subject", () => openSchemaEditor("clone"), "", createDisabled || !state.selectedSchema);
		appendAction("Global compatibility", () => openSchemaCompatibilityDialog("global"), "", readonly || !hasCapability("schema_registry.update_compatibility"));
		appendAction("Subject compatibility", () => openSchemaCompatibilityDialog("subject"), "", readonly || !subjectSelected || !hasCapability("schema_registry.update_compatibility"));
		appendAction("Delete version", () => openSchemaDeleteDialog("version"), "danger", readonly || state.selectedSchemaVersion === null || !hasCapability("schema_registry.delete_version"));
		appendAction("Delete subject", () => openSchemaDeleteDialog("subject"), "danger", readonly || !subjectSelected || !hasCapability("schema_registry.delete_subject"));
		appendSchemaContextActions(appendAction);
		return;
	}

	if (state.activeScreen === "kafka-connect") {
		const view = kafkaConnectView();
		appendAction("Connectors", () => void showKafkaConnectView("connectors"), view === "connectors" ? "primary" : "");
		appendAction("Plugins", () => void showKafkaConnectView("plugins"), view === "plugins" ? "primary" : "");
		appendKafkaConnectEndpointSelector();
		if (view === "plugins") {
			appendAction("Install from ZIP", openKafkaConnectPluginUploadDialog, "primary", !hasCapability("kafka_connect.install_plugin") || Boolean(state.data?.active_cluster.readonly));
			return;
		}
		const readonly = Boolean(state.data?.active_cluster.readonly);
		const selected = Boolean(state.selectedConnectorName);
		const stateDisabled = !hasCapability("kafka_connect.control_state") || readonly || !selected;
		appendAction("Create connector", () => openKafkaConnectEditor("create"), "primary", !hasCapability("kafka_connect.create") || readonly);
		appendAction("Replace config", () => openKafkaConnectEditor("update"), "", !hasCapability("kafka_connect.update") || readonly || !selected);
		appendAction("Offsets", openKafkaConnectOffsetsDialog, "", !selected || state.connectWorker?.capabilities?.connector_offsets === "unsupported");
		appendConnectorContextActions(appendAction);
		appendAction("Pause", () => openKafkaConnectEditor("pause"), "", stateDisabled);
		appendAction("Resume", () => openKafkaConnectEditor("resume"), "", stateDisabled);
		appendAction("Stop", () => openKafkaConnectEditor("stop"), "", stateDisabled);
		appendAction("Restart", () => openKafkaConnectEditor("restart"), "", stateDisabled);
		appendAction("Restart task", () => openKafkaConnectEditor("restart-task"), "", stateDisabled);
		appendAction("Delete", () => openKafkaConnectEditor("delete"), "danger", !hasCapability("kafka_connect.delete") || readonly || !selected);
		return;
	}

	if (state.activeScreen === "messages") {
		const featureSupported = state.clusterFeatures.find((item) => item.name === "message.produce")?.supported ?? false;
		appendAction("Produce", dispatchMessageProduce, "primary", !state.selectedMessageTopic || !hasCapability("message.produce") || Boolean(state.data?.active_cluster.readonly) || !featureSupported);
		const deleteSupported = state.clusterFeatures.find((item) => item.name === "topic.delete_records")?.supported ?? false;
		appendAction("Delete records", dispatchMessageDeleteRecords, "danger", !state.selectedMessageTopic || !hasCapability("topic.delete_records") || Boolean(state.data?.active_cluster.readonly) || !deleteSupported);
		return;
	}

	if (state.activeScreen === "consumer-groups") {
		const readonly = Boolean(state.data?.active_cluster.readonly);
		const selected = state.data?.consumer_groups?.find((group) => group.group_id === state.selectedGroup);
		const supported = (name: string) => state.clusterFeatures.find((item) => item.name === name)?.supported ?? false;
		const staticMembers = selected?.member_details?.some((member) => Boolean(member.group_instance_id)) ?? false;
		const inactive = ["", "dead", "empty"].includes((selected?.state ?? "").toLowerCase());
		appendAction("Reset offsets", dispatchConsumerOffsetReset, "primary", !selected || state.selectedGroupOffsets.length === 0 || !hasCapability("consumer_group.offset_reset") || readonly || !supported("consumer_group.offset_reset"));
		appendAction("Delete offset", dispatchConsumerOffsetDelete, "danger", !selected || state.selectedGroupOffsets.length === 0 || !hasCapability("consumer_group.offset_reset") || readonly || !supported("consumer_group.offset_delete"));
		appendAction("Remove static members", dispatchConsumerMembersRemove, "danger", !selected || !staticMembers || !hasCapability("consumer_group.remove_member") || readonly || !supported("consumer_group.remove_member"));
		appendAction("Delete group", dispatchKafkaConsumerGroupDelete, "danger", !selected || !inactive || !hasCapability("consumer_group.delete") || readonly || !supported("consumer_group.delete"));
		appendConsumerGroupTopicSelector();
		return;
	}

	if (state.activeScreen === "topics") {
		const readonly = Boolean(state.data?.active_cluster.readonly);
		const selected = state.data?.topics?.find((topic) => topic.name === state.selectedTopic);
		const supported = (name: string) => state.clusterFeatures.find((item) => item.name === name)?.supported ?? false;
		appendAction("Topics", () => dispatchTopicWorkspaceView("directory"), state.topicWorkspaceView === "directory" ? "primary" : "");
		if (selected) {
			for (const [label, view] of [["Overview", "overview"], ["Partitions", "partitions"], ["Configuration", "configuration"], ["Messages", "messages"], ["Consumer Groups", "consumer-groups"]] as const) {
				appendAction(label, () => dispatchTopicWorkspaceView(view), state.topicWorkspaceView === view ? "primary" : "");
			}
		}
		appendAction("Create topic", dispatchTopicCreate, state.topicWorkspaceView === "directory" ? "primary" : "", !hasCapability("topic.create") || readonly || !supported("topic.create"));
		if (!selected || state.topicWorkspaceView === "directory") return;
		appendAction("Produce", () => { state.selectedMessageTopic = selected.name; dispatchMessageProduce(); }, "", !hasCapability("message.produce") || readonly || !supported("message.produce"));
		appendTopicContextActions(appendAction);
		if (state.topicWorkspaceView === "partitions") appendAction("Increase partitions", dispatchTopicPartitions, "", !hasCapability("topic.manage_partitions") || readonly || !supported("topic.create_partitions"));
		if (state.topicWorkspaceView === "configuration") appendAction("Edit configuration", dispatchTopicConfigs, "", !hasCapability("topic.alter_config") || readonly || !supported("topic.alter_config"));
		if (state.topicWorkspaceView === "partitions") appendAction("Elect preferred leader", dispatchPreferredLeader, "", !hasCapability("broker.elect_leader") || readonly || !supported("broker.elect_leader"));
		const leaderless = state.selectedTopicDetail?.partitions.some((partition) => partition.leader < 0) ?? false;
		if (state.topicWorkspaceView === "partitions") appendAction("Elect unclean leader", dispatchUncleanLeader, "danger", !leaderless || !hasCapability("broker.elect_unclean_leader") || readonly || !supported("broker.elect_unclean_leader"));
		appendAction("Delete topic", dispatchTopicDelete, "danger", !hasCapability("topic.delete") || readonly || !supported("topic.delete"));
		return;
	}

	if (state.activeScreen === "acls") {
		const readonly = Boolean(state.data?.active_cluster.readonly);
		const createSupported = state.clusterFeatures.find((item) => item.name === "acl.create")?.supported ?? false;
		const deleteSupported = state.clusterFeatures.find((item) => item.name === "acl.delete")?.supported ?? false;
		appendAction("Create ACL", dispatchACLCreate, "primary", !hasCapability("acl.create") || readonly || !createSupported);
		appendAction("Import", dispatchACLImport, "", !hasCapability("acl.create") || readonly || !createSupported);
		appendAction("Export", dispatchACLExport);
		appendAction("Delete", dispatchACLDelete, "danger", !state.selectedACLKey || !hasCapability("acl.delete") || readonly || !deleteSupported);
		return;
	}

	if (state.activeScreen === "quotas") {
		const disabled = Boolean(state.data?.active_cluster.readonly) || !(state.clusterFeatures.find((item) => item.name === "quota.alter")?.supported ?? false);
		appendAction("Create quota", dispatchQuotaCreate, "primary", disabled || !hasCapability("quota.update"));
		appendAction("Import", dispatchQuotaImport, "", disabled || !hasCapability("quota.update"));
		appendAction("Export", dispatchQuotaExport);
		appendAction("Edit", dispatchQuotaEdit, "", disabled || !hasCapability("quota.update") || !state.selectedQuotaKey);
		appendAction("Delete", dispatchQuotaDelete, "danger", disabled || !hasCapability("quota.delete") || !state.selectedQuotaKey);
		return;
	}

	if (state.activeScreen === "scram") {
		const disabled = Boolean(state.data?.active_cluster.readonly) || !(state.clusterFeatures.find((item) => item.name === "scram.alter")?.supported ?? false);
		appendAction("Create credential", dispatchSCRAMCreate, "primary", disabled || !hasCapability("scram.update"));
		appendAction("Replace password", dispatchSCRAMEdit, "", disabled || !hasCapability("scram.update") || !state.selectedSCRAMKey);
		appendAction("Delete", dispatchSCRAMDelete, "danger", disabled || !hasCapability("scram.delete") || !state.selectedSCRAMKey);
		return;
	}

	if (state.activeScreen === "reassignments") {
		const disabled = !hasCapability("topic.manage_partitions") || Boolean(state.data?.active_cluster.readonly) || !(state.clusterFeatures.find((item) => item.name === "partition_reassignment.alter")?.supported ?? false);
		appendAction("Plan reassignment", dispatchReassignmentPlan, "primary", disabled);
		appendAction("Cancel selected", dispatchReassignmentCancel, "danger", disabled || !state.selectedReassignmentKey);
		return;
	}

	if (state.activeScreen === "features") {
		const disabled = !hasCapability("cluster.update_features") || Boolean(state.data?.active_cluster.readonly) || !(state.clusterFeatures.find((item) => item.name === "cluster.update_features")?.supported ?? false);
		appendAction("Update feature", dispatchClusterFeatureUpdate, "danger", disabled || !state.selectedClusterFeatureName);
		return;
	}

  if (state.activeScreen === "clusters") {
    const selected = state.clusters.find((cluster) => cluster.id === state.selectedClusterID);
		if (hasCapability("cluster.create")) appendAction("Create cluster", dispatchClusterCreate, "primary");
		if (hasCapability("cluster.view")) appendAction("Select", dispatchClusterSelectSession, "", !selected || selected.active || !selected.enabled);
		if (hasCapability("cluster.import")) appendAction("Import", dispatchClusterImport);
		if (hasCapability("cluster.read_config")) appendAction("Export", dispatchClusterExport);
		if (hasCapability("cluster.update")) appendAction("Edit", dispatchClusterEdit, "", !selected);
		if (hasCapability("cluster.update")) appendAction("Platform endpoints", openPlatformEndpointManager, "", !selected?.active);
		if (hasCapability("cluster.delete")) appendAction("Delete", dispatchClusterDelete, "danger", !selected || selected.active);
    return;
  }

  if (state.activeScreen === "certificates" && hasCapability("secret.read")) {
    appendAction("TLS", () => dispatchConnectionMaterialMode("tls"), state.connectionMaterialMode === "tls" ? "primary" : "");
    appendAction("Kerberos", () => dispatchConnectionMaterialMode("kerberos"), state.connectionMaterialMode === "kerberos" ? "primary" : "");
    if (state.connectionMaterialMode === "kerberos") {
      const selected = state.kerberosMaterials.find((item) => item.id === state.selectedKerberosMaterialID);
      appendAction("Add", dispatchKerberosMaterialAdd, "primary", !hasCapability("secret.create"));
      appendAction("Replace", dispatchKerberosMaterialReplace, "", !hasCapability("secret.update") || !selected);
      appendAction("Delete", dispatchKerberosMaterialDelete, "danger", !hasCapability("secret.delete") || !selected || selected.reference_count > 0);
    } else {
      const selected = state.certificateMaterials.find((item) => item.id === state.selectedCertificateID);
      appendAction("Add", dispatchCertificateAdd, "primary", !hasCapability("secret.create"));
      appendAction("Replace", dispatchCertificateReplace, "", !hasCapability("secret.update") || !selected);
      appendAction("Delete", dispatchCertificateDelete, "danger", !hasCapability("secret.delete") || !selected || selected.reference_count > 0);
    }
  }
}

function appendKSQLEndpointSelector(): void {
	appendPlatformEndpointSelector("Endpoint", "ksqlDB endpoint", state.ksqlEndpoints, state.selectedKSQLEndpointID, dispatchKSQLEndpointSelect);
}

function appendKafkaConnectEndpointSelector(): void {
	if (state.connectEndpoints.length < 2) return;
	appendPlatformEndpointSelector("Worker", "Kafka Connect endpoint", state.connectEndpoints, state.selectedConnectEndpointID, dispatchKafkaConnectEndpointSelect);
}

function appendPlatformEndpointSelector(labelText: string, ariaLabel: string, endpoints: typeof state.ksqlEndpoints, selectedID: string | null, selectEndpoint: (id: string) => void): void {
  const label = document.createElement("label");
  label.className = "ksql-endpoint-selector";
  label.append(labelText);
  const select = document.createElement("select");
  select.setAttribute("aria-label", ariaLabel);
  if (endpoints.length === 0) select.add(new Option("Not configured", ""));
  for (const endpoint of endpoints) {
    const suffix = [endpoint.default ? "default" : "", endpoint.health_status].filter(Boolean).join(", ");
    select.add(new Option(`${endpoint.name}${suffix ? ` (${suffix})` : ""}`, endpoint.id));
  }
  select.value = selectedID ?? "";
  select.disabled = endpoints.length < 2;
  select.addEventListener("change", () => { if (select.value) selectEndpoint(select.value); });
  label.append(select);
  elements.screenActions.append(label);
}

function appendAction(label: string, handler: () => void, variant = "", disabled = false): void {
  const button = document.createElement("button");
  button.type = "button";
  button.className = `action-button${variant ? ` ${variant}` : ""}`;
  button.textContent = label;
  button.disabled = disabled;
  button.addEventListener("click", handler);
  elements.screenActions.append(button);
}
