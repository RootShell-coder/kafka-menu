import { chooseACLImport, exportACLSettings } from "./acls-transfer";
import { showACLCreateDialog, showACLDeleteDialog } from "./acls-edit";
import { showAuditFiltersDialog } from "./audit-filters";
import { showBrokerConfigEditor } from "./broker-configs-edit";
import { refreshBrokerConfigs, refreshBrokerStorage } from "./brokers-load";
import { deleteSelectedCertificate, showAddCertificateDialog, showReplaceCertificateDialog } from "./certificates-edit";
import { refreshCertificates } from "./certificates";
import { refreshClusterMembers } from "./cluster-members";
import { deleteSelectedCluster, showCreateClusterDialog, showEditSelectedClusterDialog } from "./clusters-edit";
import { selectSessionCluster } from "./clusters-select";
import { chooseClusterImport, exportClusterSettings } from "./clusters-transfer";
import { refreshClusterTest } from "./clusters";
import { showClusterFeatureUpdateDialog } from "./cluster-features-edit";
import { showConsumerGroupMutationDialog, type ConsumerGroupMutationMode } from "./consumer-groups-edit";
import { elements } from "./dom";
import {
  type ClusterSelectDetail,
  type SessionContextInvalidatedDetail,
  aclCreateEvent,
  aclDeleteEvent,
  aclExportEvent,
  aclImportEvent,
  auditFiltersEvent,
  brokerConfigEditEvent,
  brokerConfigsViewEvent,
  brokerViewToggleEvent,
  certificateAddEvent,
  certificateDeleteEvent,
  certificateReplaceEvent,
  clusterCreateEvent,
  clusterDeleteEvent,
  clusterEditEvent,
  clusterExportEvent,
  clusterFeatureUpdateEvent,
  clusterImportEvent,
  clusterMembersUpdatedEvent,
  clusterSelectEvent,
  clusterSelectSessionEvent,
  connectionMaterialModeEvent,
  consumerGroupMutationEvent,
  groupCreateEvent,
  groupDeleteEvent,
  groupEditEvent,
  kerberosMaterialAddEvent,
  kerberosMaterialDeleteEvent,
  kerberosMaterialReplaceEvent,
  messageDeleteRecordsEvent,
  messageProduceEvent,
  preferredLeaderEvent,
  quotaExportEvent,
  quotaImportEvent,
  quotaMutationEvent,
  reassignmentCancelEvent,
  reassignmentPlanEvent,
  roleArchiveEvent,
  roleCloneEvent,
  roleCreateEvent,
  roleDeleteEvent,
  roleEditEvent,
  scramMutationEvent,
  sessionContextInvalidatedEvent,
  topicMutationEvent,
  uncleanLeaderEvent,
} from "./events";
import { deleteSelectedGroup, showCreateGroupDialog, showEditSelectedGroupDialog } from "./groups-edit";
import { deleteSelectedKerberosMaterial, showAddKerberosMaterialDialog, showReplaceKerberosMaterialDialog } from "./kerberos-materials-edit";
import { refreshKerberosMaterials } from "./kerberos-materials";
import { showPreferredLeaderDialog } from "./leadership-edit";
import { showDeleteRecordsDialog } from "./messages-delete-records";
import { showMessageProduceDialog } from "./messages-produce";
import { chooseQuotaImport, exportQuotaSettings } from "./quotas-transfer";
import { showQuotaMutationDialog, type QuotaMutationMode } from "./quotas-edit";
import { showReassignmentCancelDialog, showReassignmentPlanDialog } from "./reassignments-edit";
import { render, renderResourceTable } from "./render";
import { archiveSelectedRole, deleteSelectedRole, showCloneSelectedRoleDialog, showCreateRoleDialog, showEditSelectedRoleDialog } from "./roles-edit";
import { screenFromLocation } from "./routing";
import { showSCRAMMutationDialog, type SCRAMMutationMode } from "./scram-edit";
import { cancelScreenRequests } from "./request-lifecycle";
import { requestMutationRefresh, requestScreenRefresh } from "./session-refresh-watcher";
import { state } from "./state";
import { clearServerTable, resetCurrentTablePage } from "./table-view";
import { showTopicMutationDialog, type TopicMutationMode } from "./topics-edit";
import { showUncleanLeaderDialog } from "./unclean-leadership-edit";

export function bindApplicationEvents(refreshShell: () => Promise<void>): void {
  bindBrokerEvents();
  bindMutationDialogEvents();
  bindAccessEvents();
  bindClusterEvents(refreshShell);
  bindRoutingEvents();
}

function bindBrokerEvents(): void {
  window.addEventListener(brokerViewToggleEvent, (event) => {
    const mode = (event as CustomEvent<"topology" | "storage">).detail;
    clearServerTable("brokers");
    resetCurrentTablePage();
    state.brokerView = mode;
    if (mode === "storage") void refreshBrokerStorage(); else renderResourceTable();
  });
  window.addEventListener(brokerConfigsViewEvent, () => {
    clearServerTable("brokers");
    resetCurrentTablePage();
    state.brokerView = "configs";
    void refreshBrokerConfigs();
  });
  window.addEventListener(brokerConfigEditEvent, showBrokerConfigEditor);
}

function bindMutationDialogEvents(): void {
  window.addEventListener(messageProduceEvent, showMessageProduceDialog);
  window.addEventListener(messageDeleteRecordsEvent, showDeleteRecordsDialog);
  window.addEventListener(topicMutationEvent, (event) => void showTopicMutationDialog((event as CustomEvent<TopicMutationMode>).detail));
  window.addEventListener(aclCreateEvent, showACLCreateDialog);
  window.addEventListener(aclDeleteEvent, showACLDeleteDialog);
  window.addEventListener(aclImportEvent, chooseACLImport);
  window.addEventListener(aclExportEvent, () => void exportACLSettings());
  window.addEventListener(quotaMutationEvent, (event) => showQuotaMutationDialog((event as CustomEvent<QuotaMutationMode>).detail));
  window.addEventListener(quotaImportEvent, chooseQuotaImport);
  window.addEventListener(quotaExportEvent, () => void exportQuotaSettings());
  window.addEventListener(scramMutationEvent, (event) => showSCRAMMutationDialog((event as CustomEvent<SCRAMMutationMode>).detail));
  window.addEventListener(reassignmentPlanEvent, showReassignmentPlanDialog);
  window.addEventListener(reassignmentCancelEvent, showReassignmentCancelDialog);
  window.addEventListener(preferredLeaderEvent, () => void showPreferredLeaderDialog());
  window.addEventListener(uncleanLeaderEvent, () => void showUncleanLeaderDialog());
  window.addEventListener(clusterFeatureUpdateEvent, showClusterFeatureUpdateDialog);
  window.addEventListener(consumerGroupMutationEvent, (event) => showConsumerGroupMutationDialog((event as CustomEvent<ConsumerGroupMutationMode>).detail));
}

function bindAccessEvents(): void {
  window.addEventListener(groupCreateEvent, showCreateGroupDialog);
  window.addEventListener(groupEditEvent, showEditSelectedGroupDialog);
  window.addEventListener(groupDeleteEvent, () => refreshAfter(deleteSelectedGroup()));
  window.addEventListener(roleCreateEvent, showCreateRoleDialog);
  window.addEventListener(roleEditEvent, showEditSelectedRoleDialog);
  window.addEventListener(roleDeleteEvent, () => refreshAfter(deleteSelectedRole()));
  window.addEventListener(roleCloneEvent, showCloneSelectedRoleDialog);
  window.addEventListener(roleArchiveEvent, () => refreshAfter(archiveSelectedRole()));
}

function bindClusterEvents(refreshShell: () => Promise<void>): void {
  window.addEventListener(clusterSelectEvent, (event) => {
    const id = (event as CustomEvent<ClusterSelectDetail>).detail?.id;
    if (!id) return;
    void refreshClusterTest(id);
    void refreshClusterMembers(id);
  });
  window.addEventListener(clusterMembersUpdatedEvent, () => renderResourceTable());
  window.addEventListener(clusterCreateEvent, () => void showCreateClusterDialog());
  window.addEventListener(clusterEditEvent, () => void showEditSelectedClusterDialog());
  window.addEventListener(clusterImportEvent, chooseClusterImport);
  window.addEventListener(clusterExportEvent, () => void exportClusterSettings());
  window.addEventListener(clusterDeleteEvent, () => refreshAfter(deleteSelectedCluster()));
  window.addEventListener(clusterSelectSessionEvent, () => {
    void selectSessionCluster().then((ok) => { if (ok) void refreshShell(); });
  });
  window.addEventListener(sessionContextInvalidatedEvent, (event) => {
    if ((event as CustomEvent<SessionContextInvalidatedDetail>).detail?.reason) void refreshShell();
  });
  window.addEventListener(certificateAddEvent, showAddCertificateDialog);
  window.addEventListener(certificateReplaceEvent, showReplaceCertificateDialog);
  window.addEventListener(certificateDeleteEvent, () => void deleteSelectedCertificate());
  window.addEventListener(kerberosMaterialAddEvent, showAddKerberosMaterialDialog);
  window.addEventListener(kerberosMaterialReplaceEvent, showReplaceKerberosMaterialDialog);
  window.addEventListener(kerberosMaterialDeleteEvent, () => void deleteSelectedKerberosMaterial());
  window.addEventListener(connectionMaterialModeEvent, (event) => changeConnectionMaterialMode(event));
  window.addEventListener(auditFiltersEvent, showAuditFiltersDialog);
}

function bindRoutingEvents(): void {
  window.addEventListener("popstate", () => {
    const screen = screenFromLocation();
    if (!screen || screen === state.activeScreen) return;
    cancelScreenRequests();
    state.activeScreen = screen;
    state.filter = "";
    elements.topicFilter.value = "";
    render();
    requestScreenRefresh();
  });
}

function changeConnectionMaterialMode(event: Event): void {
  const mode = (event as CustomEvent<{ mode?: "tls" | "kerberos" }>).detail?.mode;
  if (!mode || mode === state.connectionMaterialMode) return;
  state.connectionMaterialMode = mode;
  state.filter = "";
  elements.topicFilter.value = "";
  render();
  if (mode === "kerberos") void refreshKerberosMaterials(); else void refreshCertificates();
}

function refreshAfter(result: Promise<boolean>): void {
  void result.then((ok) => { if (ok) requestMutationRefresh(); });
}
