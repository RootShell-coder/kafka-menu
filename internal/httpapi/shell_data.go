package httpapi

func navigationItems() []NavigationItem {
	return []NavigationItem{
		{Group: "Kafka", Key: "overview", Label: "Overview", Active: true},
		{Group: "Kafka", Key: "brokers", Label: "Brokers"},
		{Group: "Kafka", Key: "topics", Label: "Topics & Messages"},
		{Group: "Kafka", Key: "consumer-groups", Label: "Consumer Groups"},
		{Group: "Kafka", Key: "reassignments", Label: "Reassignments"},
		{Group: "Kafka", Key: "features", Label: "Features"},
		{Group: "Governance", Key: "acls", Label: "ACLs"},
		{Group: "Governance", Key: "quotas", Label: "Quotas"},
		{Group: "Governance", Key: "scram", Label: "SCRAM"},
		{Group: "Platform", Key: "schema-registry", Label: "Schema Registry"},
		{Group: "Platform", Key: "ksql", Label: "ksqlDB"},
		{Group: "Platform", Key: "kafka-connect", Label: "Kafka Connect"},
		{Group: "System", Key: "clusters", Label: "Clusters"},
		{Group: "System", Key: "certificates", Label: "Connection Materials"},
		{Group: "System", Key: "users", Label: "Users"},
		{Group: "System", Key: "audit", Label: "Audit"},
		{Group: "System", Key: "operations", Label: "Operations"},
		{Group: "System", Key: "settings", Label: "Settings"},
	}
}

func apiStrategy() APIStrategy {
	return APIStrategy{
		Mode:    "grpc-first",
		Primary: "gRPC services for typed backend API and streaming updates",
		Browser: "gRPC-Web through Traefik or thin HTTP bridge when browser support is simpler",
		Streaming: []string{
			"watch cluster metadata snapshots",
			"stream long-running operation progress",
			"push audit tail and status changes",
		},
		Notes: []string{
			"core packages stay UI-independent",
			"API DTOs do not expose secret values",
			"large tables must use paging, filters, field masks and cancellation",
		},
	}
}
