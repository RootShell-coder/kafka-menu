import type { NavigationItem } from "../api/types";
import type { ScreenKey } from "./state";
import { state } from "./state";

interface ScreenAccessRule {
  capability: string;
}

const screenRules: Record<ScreenKey, ScreenAccessRule> = {
  overview: { capability: "cluster.view" },
  brokers: { capability: "broker.view" },
  topics: { capability: "topic.list" },
  "consumer-groups": { capability: "consumer_group.view" },
  messages: { capability: "message.read" },
  audit: { capability: "audit.view" },
  "schema-registry": { capability: "schema_registry.read" },
  ksql: { capability: "ksqldb.metadata_read" },
  "kafka-connect": { capability: "kafka_connect.read" },
  acls: { capability: "acl.view" },
  quotas: { capability: "quota.view" },
  scram: { capability: "scram.view" },
  reassignments: { capability: "topic.view" },
  features: { capability: "cluster.view" },
  operations: { capability: "cluster.view" },
  clusters: { capability: "cluster.view" },
  certificates: { capability: "secret.read" },
  users: { capability: "user_admin.read" },
  groups: { capability: "user_admin.read" },
  roles: { capability: "user_admin.read" },
  settings: { capability: "settings.view" },
};

export function canAccessScreen(screen: ScreenKey): boolean {
  const rule = screenRules[screen];
  const effective = state.effectiveAccess;
  return Boolean(effective?.capabilities.some((capability) => capability.name === rule.capability && capability.allowed));
}

export function hasCapability(capabilityName: string): boolean {
  const effective = state.effectiveAccess;
  return Boolean(effective?.capabilities.some((capability) => capability.name === capabilityName && capability.allowed));
}

export function firstAccessibleScreen(items: NavigationItem[], mapper: (key: string) => ScreenKey | null): ScreenKey {
  for (const item of items) {
    const screen = mapper(item.key);
    if (screen && canAccessScreen(screen)) {
      return screen;
    }
  }
  return "overview";
}
