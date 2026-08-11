import type { ScreenKey } from "./state";

interface ScreenMeta {
  title: string;
  description: string;
  filter: string;
  details: string;
}

const screens: Record<ScreenKey, ScreenMeta> = {
  overview: { title: "Overview", description: "Cluster health and metadata at a glance.", filter: "Filter topics", details: "Topic details" },
  brokers: { title: "Brokers", description: "Broker topology, controller and connection state.", filter: "Filter brokers", details: "Broker details" },
  topics: { title: "Topics & Messages", description: "Create and configure topics, then read or publish records in the selected topic.", filter: "Filter topics", details: "Topic details" },
  "consumer-groups": { title: "Consumer Groups", description: "Membership, protocol and partition lag.", filter: "Filter consumer groups", details: "Group details" },
  messages: { title: "Topic messages", description: "Bounded reads and controlled production in the selected topic.", filter: "Filter messages", details: "Message details" },
  audit: { title: "Audit", description: "Application actions and authorization decisions.", filter: "Filter audit events", details: "Audit event" },
  "schema-registry": { title: "Schema Registry", description: "Subjects, versions and compatibility.", filter: "Filter schema subjects", details: "Schema details" },
  ksql: { title: "ksqlDB", description: "Streams, tables, queries and bounded previews.", filter: "Filter ksqlDB objects", details: "Object details" },
  "kafka-connect": { title: "Kafka Connect", description: "Connectors, task health and installed plugins.", filter: "Filter connectors", details: "Connector details" },
  acls: { title: "ACLs", description: "Kafka access control bindings.", filter: "Filter ACLs", details: "ACL details" },
  quotas: { title: "Quotas", description: "Kafka client quota configuration.", filter: "Filter quotas", details: "Quota details" },
  scram: { title: "SCRAM", description: "Credential metadata without secret material.", filter: "Filter SCRAM credentials", details: "Credential details" },
  reassignments: { title: "Partition Reassignment", description: "Current partition movement state.", filter: "Filter reassignments", details: "Reassignment details" },
  features: { title: "Cluster Features", description: "Supported and finalized Kafka feature levels.", filter: "Filter features", details: "Feature details" },
  operations: { title: "Operations", description: "Durable Kafka mutation progress and reconciliation.", filter: "Filter operations", details: "Operation details" },
  clusters: { title: "Clusters", description: "Stored connections and availability checks.", filter: "Filter clusters", details: "Cluster details" },
  certificates: { title: "Connection Materials", description: "Managed TLS and Kerberos metadata without file content.", filter: "Filter materials", details: "Material details" },
  users: { title: "Users", description: "Search the Keycloak user directory and assign local Kafka Menu roles.", filter: "Search username, subject, provider, profile or role", details: "User roles and access" },
  groups: { title: "Groups", description: "Kafka Menu groups, capabilities and resource scopes.", filter: "Filter groups", details: "Group details" },
  roles: { title: "Roles", description: "Reusable AKHQ-style resource and action permissions.", filter: "Filter roles", details: "Role details" },
  settings: { title: "Settings", description: "Runtime, access and platform configuration.", filter: "Filter settings", details: "Setting details" },
};

export function screenMeta(screen: ScreenKey): ScreenMeta {
  return screens[screen];
}
