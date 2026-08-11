import { state } from "./state";

const screenRequestKeys = [
  "resourceAbort", "brokerDetailsAbort", "clusterMembersAbort", "clustersAbort",
  "certificatesAbort", "kerberosMaterialsAbort", "clusterTestAbort", "settingsAbort",
  "groupsAbort", "previewEffectiveAccessAbort", "topicDetailAbort", "topicConsumerGroupsAbort", "groupOffsetsAbort",
  "messageDetailAbort", "messagesAbort", "auditAbort", "schemaAbort", "schemaSummaryAbort", "schemaDetailAbort", "ksqlAbort",
  "ksqlDetailAbort", "connectAbort", "aclsAbort", "quotasAbort", "scramAbort", "reassignmentsAbort",
  "clusterFeatureLevelsAbort", "operationsAbort",
] as const;

export function cancelScreenRequests(): void {
  for (const key of screenRequestKeys) {
    state[key]?.abort();
    state[key] = null;
  }
}
