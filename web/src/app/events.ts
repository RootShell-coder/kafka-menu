export const topicSelectEvent = "kafkamenu:topic-select";
export const groupSelectEvent = "kafkamenu:group-select";
export const messageTopicSelectEvent = "kafkamenu:message-topic-select";
export const schemaSubjectSelectEvent = "kafkamenu:schema-subject-select";
export const ksqlObjectSelectEvent = "kafkamenu:ksql-object-select";
export const ksqlEndpointSelectEvent = "kafkamenu:ksql-endpoint-select";
export const kafkaConnectEndpointSelectEvent = "kafkamenu:kafka-connect-endpoint-select";
export const clusterSelectEvent = "kafkamenu:cluster-select";
export const clusterCreateEvent = "kafkamenu:cluster-create";
export const clusterEditEvent = "kafkamenu:cluster-edit";
export const clusterDeleteEvent = "kafkamenu:cluster-delete";
export const clusterSelectSessionEvent = "kafkamenu:cluster-select-session";
export const clusterMembersUpdatedEvent = "kafkamenu:cluster-members-updated";
export const clusterImportEvent = "kafkamenu:cluster-import";
export const clusterExportEvent = "kafkamenu:cluster-export";
export const clustersChangedEvent = "kafkamenu:clusters-changed";
export const screenChangedEvent = "kafkamenu:screen-changed";
export const auditFiltersEvent = "kafkamenu:audit-filters";
export const groupCreateEvent = "kafkamenu:group-create";
export const groupEditEvent = "kafkamenu:group-edit";
export const groupDeleteEvent = "kafkamenu:group-delete";
export const groupAssignmentChangedEvent = "kafkamenu:group-assignment-changed";
export const roleCreateEvent = "kafkamenu:role-create";
export const roleEditEvent = "kafkamenu:role-edit";
export const roleDeleteEvent = "kafkamenu:role-delete";
export const roleCloneEvent = "kafkamenu:role-clone";
export const roleArchiveEvent = "kafkamenu:role-archive";
export const certificateAddEvent = "kafkamenu:certificate-add";
export const certificateReplaceEvent = "kafkamenu:certificate-replace";
export const certificateDeleteEvent = "kafkamenu:certificate-delete";
export const certificatesChangedEvent = "kafkamenu:certificates-changed";
export const connectionMaterialModeEvent = "kafkamenu:connection-material-mode";
export const kerberosMaterialAddEvent = "kafkamenu:kerberos-material-add";
export const kerberosMaterialReplaceEvent = "kafkamenu:kerberos-material-replace";
export const kerberosMaterialDeleteEvent = "kafkamenu:kerberos-material-delete";
export const kerberosMaterialsChangedEvent = "kafkamenu:kerberos-materials-changed";
export const sessionContextInvalidatedEvent = "kafkamenu:session-context-invalidated";
export const brokerViewToggleEvent = "kafkamenu:broker-view-toggle";
export const brokerConfigsViewEvent = "kafkamenu:broker-configs-view";
export const brokerConfigEditEvent = "kafkamenu:broker-config-edit";
export const brokerConfigChangedEvent = "kafkamenu:broker-config-changed";
export const messageProduceEvent = "kafkamenu:message-produce";
export const messageDeleteRecordsEvent = "kafkamenu:message-delete-records";
export const topicMutationEvent = "kafkamenu:topic-mutation";
export const topicMessagesViewEvent = "kafkamenu:topic-messages-view";
export const topicWorkspaceViewEvent = "kafkamenu:topic-workspace-view";
export const topicsChangedEvent = "kafkamenu:topics-changed";
export const aclCreateEvent = "kafkamenu:acl-create";
export const aclDeleteEvent = "kafkamenu:acl-delete";
export const aclsChangedEvent = "kafkamenu:acls-changed";
export const aclImportEvent = "kafkamenu:acl-import";
export const aclExportEvent = "kafkamenu:acl-export";
export const quotaMutationEvent = "kafkamenu:quota-mutation";
export const quotasChangedEvent = "kafkamenu:quotas-changed";
export const quotaImportEvent = "kafkamenu:quota-import";
export const quotaExportEvent = "kafkamenu:quota-export";
export const scramMutationEvent = "kafkamenu:scram-mutation";
export const scramChangedEvent = "kafkamenu:scram-changed";
export const reassignmentPlanEvent = "kafkamenu:reassignment-plan";
export const reassignmentCancelEvent = "kafkamenu:reassignment-cancel";
export const reassignmentsChangedEvent = "kafkamenu:reassignments-changed";
export const preferredLeaderEvent = "kafkamenu:preferred-leader";
export const uncleanLeaderEvent = "kafkamenu:unclean-leader";
export const clusterFeatureUpdateEvent = "kafkamenu:cluster-feature-update";
export const clusterFeaturesChangedEvent = "kafkamenu:cluster-features-changed";
export const consumerGroupMutationEvent = "kafkamenu:consumer-group-mutation";
export const consumerGroupsChangedEvent = "kafkamenu:consumer-groups-changed";
export const schemaRegistryChangedEvent = "kafkamenu:schema-registry-changed";
export const groupOffsetsNextEvent = "kafkamenu:group-offsets-next";
export const groupOffsetsPreviousEvent = "kafkamenu:group-offsets-previous";

export function dispatchBrokerTopologyView(): void { window.dispatchEvent(new CustomEvent(brokerViewToggleEvent, { detail: "topology" })); }
export function dispatchBrokerStorageView(): void { window.dispatchEvent(new CustomEvent(brokerViewToggleEvent, { detail: "storage" })); }
export function dispatchBrokerConfigsView(): void { window.dispatchEvent(new Event(brokerConfigsViewEvent)); }
export function dispatchBrokerConfigEdit(): void { window.dispatchEvent(new Event(brokerConfigEditEvent)); }
export function dispatchBrokerConfigChanged(): void { window.dispatchEvent(new Event(brokerConfigChangedEvent)); }
export function dispatchMessageProduce(): void { window.dispatchEvent(new Event(messageProduceEvent)); }
export function dispatchMessageDeleteRecords(): void { window.dispatchEvent(new Event(messageDeleteRecordsEvent)); }
export function dispatchTopicCreate(): void { window.dispatchEvent(new CustomEvent(topicMutationEvent, { detail: "create" })); }
export function dispatchTopicPartitions(): void { window.dispatchEvent(new CustomEvent(topicMutationEvent, { detail: "partitions" })); }
export function dispatchTopicConfigs(): void { window.dispatchEvent(new CustomEvent(topicMutationEvent, { detail: "configs" })); }
export function dispatchTopicDelete(): void { window.dispatchEvent(new CustomEvent(topicMutationEvent, { detail: "delete" })); }
export function dispatchTopicMessagesView(): void { window.dispatchEvent(new Event(topicMessagesViewEvent)); }
export function dispatchTopicWorkspaceView(view: import("./state").TopicWorkspaceView): void { window.dispatchEvent(new CustomEvent(topicWorkspaceViewEvent, { detail: view })); }
export function dispatchTopicsChanged(): void { window.dispatchEvent(new Event(topicsChangedEvent)); }
export function dispatchACLCreate(): void { window.dispatchEvent(new Event(aclCreateEvent)); }
export function dispatchACLDelete(): void { window.dispatchEvent(new Event(aclDeleteEvent)); }
export function dispatchACLsChanged(): void { window.dispatchEvent(new Event(aclsChangedEvent)); }
export function dispatchACLImport(): void { window.dispatchEvent(new Event(aclImportEvent)); }
export function dispatchACLExport(): void { window.dispatchEvent(new Event(aclExportEvent)); }
export function dispatchQuotaCreate(): void { window.dispatchEvent(new CustomEvent(quotaMutationEvent, { detail: "create" })); }
export function dispatchQuotaEdit(): void { window.dispatchEvent(new CustomEvent(quotaMutationEvent, { detail: "edit" })); }
export function dispatchQuotaDelete(): void { window.dispatchEvent(new CustomEvent(quotaMutationEvent, { detail: "delete" })); }
export function dispatchQuotasChanged(): void { window.dispatchEvent(new Event(quotasChangedEvent)); }
export function dispatchQuotaImport(): void { window.dispatchEvent(new Event(quotaImportEvent)); }
export function dispatchQuotaExport(): void { window.dispatchEvent(new Event(quotaExportEvent)); }
export function dispatchSCRAMCreate(): void { window.dispatchEvent(new CustomEvent(scramMutationEvent, { detail: "create" })); }
export function dispatchSCRAMEdit(): void { window.dispatchEvent(new CustomEvent(scramMutationEvent, { detail: "edit" })); }
export function dispatchSCRAMDelete(): void { window.dispatchEvent(new CustomEvent(scramMutationEvent, { detail: "delete" })); }
export function dispatchSCRAMChanged(): void { window.dispatchEvent(new Event(scramChangedEvent)); }
export function dispatchReassignmentPlan(): void { window.dispatchEvent(new Event(reassignmentPlanEvent)); }
export function dispatchReassignmentCancel(): void { window.dispatchEvent(new Event(reassignmentCancelEvent)); }
export function dispatchReassignmentsChanged(): void { window.dispatchEvent(new Event(reassignmentsChangedEvent)); }
export function dispatchPreferredLeader(): void { window.dispatchEvent(new Event(preferredLeaderEvent)); }
export function dispatchUncleanLeader(): void { window.dispatchEvent(new Event(uncleanLeaderEvent)); }
export function dispatchClusterFeatureUpdate(): void { window.dispatchEvent(new Event(clusterFeatureUpdateEvent)); }
export function dispatchClusterFeaturesChanged(): void { window.dispatchEvent(new Event(clusterFeaturesChangedEvent)); }
export function dispatchConsumerOffsetReset(): void { window.dispatchEvent(new CustomEvent(consumerGroupMutationEvent, { detail: "reset" })); }
export function dispatchConsumerOffsetDelete(): void { window.dispatchEvent(new CustomEvent(consumerGroupMutationEvent, { detail: "delete-offset" })); }
export function dispatchConsumerMembersRemove(): void { window.dispatchEvent(new CustomEvent(consumerGroupMutationEvent, { detail: "remove-members" })); }
export function dispatchKafkaConsumerGroupDelete(): void { window.dispatchEvent(new CustomEvent(consumerGroupMutationEvent, { detail: "delete-group" })); }
export function dispatchConsumerGroupsChanged(): void { window.dispatchEvent(new Event(consumerGroupsChangedEvent)); }
export function dispatchSchemaRegistryChanged(): void { window.dispatchEvent(new Event(schemaRegistryChangedEvent)); }
export function dispatchGroupOffsetsNext(): void { window.dispatchEvent(new Event(groupOffsetsNextEvent)); }
export function dispatchGroupOffsetsPrevious(): void { window.dispatchEvent(new Event(groupOffsetsPreviousEvent)); }

export interface SessionContextInvalidatedDetail {
  reason: string;
}

export interface TopicSelectDetail {
  name: string;
}

export interface GroupSelectDetail {
  groupID: string;
}

export interface MessageTopicSelectDetail {
  topic: string;
}

export interface SchemaSubjectSelectDetail {
  subject: string;
}

export interface KSQLObjectSelectDetail {
  name: string;
}

export interface KSQLEndpointSelectDetail {
  id: string;
}

export interface KafkaConnectEndpointSelectDetail {
  id: string;
}

export interface ClusterSelectDetail {
  id: string;
}

export function dispatchTopicSelect(name: string): void {
  window.dispatchEvent(new CustomEvent<TopicSelectDetail>(topicSelectEvent, { detail: { name } }));
}

export function dispatchGroupSelect(groupID: string): void {
  window.dispatchEvent(new CustomEvent<GroupSelectDetail>(groupSelectEvent, { detail: { groupID } }));
}

export function dispatchMessageTopicSelect(topic: string): void {
  window.dispatchEvent(new CustomEvent<MessageTopicSelectDetail>(messageTopicSelectEvent, { detail: { topic } }));
}

export function dispatchSchemaSubjectSelect(subject: string): void {
  window.dispatchEvent(new CustomEvent<SchemaSubjectSelectDetail>(schemaSubjectSelectEvent, { detail: { subject } }));
}

export function dispatchKSQLObjectSelect(name: string): void {
  window.dispatchEvent(new CustomEvent<KSQLObjectSelectDetail>(ksqlObjectSelectEvent, { detail: { name } }));
}

export function dispatchKSQLEndpointSelect(id: string): void {
  window.dispatchEvent(new CustomEvent<KSQLEndpointSelectDetail>(ksqlEndpointSelectEvent, { detail: { id } }));
}

export function dispatchKafkaConnectEndpointSelect(id: string): void {
  window.dispatchEvent(new CustomEvent<KafkaConnectEndpointSelectDetail>(kafkaConnectEndpointSelectEvent, { detail: { id } }));
}

export function dispatchClusterSelect(id: string): void {
  window.dispatchEvent(new CustomEvent<ClusterSelectDetail>(clusterSelectEvent, { detail: { id } }));
}

export function dispatchScreenChanged(): void {
  window.dispatchEvent(new Event(screenChangedEvent));
}

export function dispatchAuditFilters(): void { window.dispatchEvent(new Event(auditFiltersEvent)); }

export function dispatchClusterCreate(): void {
  window.dispatchEvent(new Event(clusterCreateEvent));
}

export function dispatchClusterEdit(): void {
  window.dispatchEvent(new Event(clusterEditEvent));
}

export function dispatchClusterDelete(): void {
  window.dispatchEvent(new Event(clusterDeleteEvent));
}

export function dispatchClusterSelectSession(): void {
	window.dispatchEvent(new Event(clusterSelectSessionEvent));
}

export function dispatchClusterImport(): void {
  window.dispatchEvent(new Event(clusterImportEvent));
}

export function dispatchClusterExport(): void {
  window.dispatchEvent(new Event(clusterExportEvent));
}

export function dispatchGroupCreate(): void {
  window.dispatchEvent(new Event(groupCreateEvent));
}
export function dispatchRoleCreate(): void { window.dispatchEvent(new Event(roleCreateEvent)); }
export function dispatchRoleEdit(): void { window.dispatchEvent(new Event(roleEditEvent)); }
export function dispatchRoleDelete(): void { window.dispatchEvent(new Event(roleDeleteEvent)); }
export function dispatchRoleClone(): void { window.dispatchEvent(new Event(roleCloneEvent)); }
export function dispatchRoleArchive(): void { window.dispatchEvent(new Event(roleArchiveEvent)); }

export function dispatchGroupEdit(): void {
  window.dispatchEvent(new Event(groupEditEvent));
}

export function dispatchGroupDelete(): void {
  window.dispatchEvent(new Event(groupDeleteEvent));
}

export function dispatchGroupAssignmentChanged(): void {
	window.dispatchEvent(new Event(groupAssignmentChangedEvent));
}

export function dispatchCertificateAdd(): void { window.dispatchEvent(new Event(certificateAddEvent)); }
export function dispatchCertificateReplace(): void { window.dispatchEvent(new Event(certificateReplaceEvent)); }
export function dispatchCertificateDelete(): void { window.dispatchEvent(new Event(certificateDeleteEvent)); }
export function dispatchConnectionMaterialMode(mode: "tls" | "kerberos"): void { window.dispatchEvent(new CustomEvent(connectionMaterialModeEvent, { detail: { mode } })); }
export function dispatchKerberosMaterialAdd(): void { window.dispatchEvent(new Event(kerberosMaterialAddEvent)); }
export function dispatchKerberosMaterialReplace(): void { window.dispatchEvent(new Event(kerberosMaterialReplaceEvent)); }
export function dispatchKerberosMaterialDelete(): void { window.dispatchEvent(new Event(kerberosMaterialDeleteEvent)); }
