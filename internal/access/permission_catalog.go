package access

type PermissionDescriptor struct {
	Category      string
	ResourceLabel string
	ActionLabel   string
}

var resourceDescriptors = map[Resource]struct {
	category string
	label    string
}{
	ResourceCluster:        {"Kafka", "Clusters"},
	ResourceNode:           {"Kafka", "Brokers"},
	ResourceTopic:          {"Kafka", "Topics"},
	ResourceTopicData:      {"Kafka", "Topic data"},
	ResourceConsumerGroup:  {"Kafka", "Consumer groups"},
	ResourceACL:            {"Governance", "ACLs"},
	ResourceSCRAM:          {"Governance", "SCRAM credentials"},
	ResourceQuota:          {"Governance", "Client quotas"},
	ResourceSchema:         {"Platform", "Schema Registry"},
	ResourceKSQLDB:         {"Platform", "ksqlDB"},
	ResourceConnectCluster: {"Platform", "Kafka Connect clusters"},
	ResourceConnector:      {"Platform", "Kafka Connect connectors"},
	ResourceAudit:          {"System", "Audit"},
	ResourceSettings:       {"System", "Settings"},
	ResourceSecret:         {"System", "Connection materials"},
	ResourceUserAdmin:      {"System", "User administration"},
}

var actionLabels = map[Action]string{
	ActionRead:               "Read",
	ActionCreate:             "Create",
	ActionUpdate:             "Update",
	ActionDelete:             "Delete",
	ActionReadConfig:         "Read configuration",
	ActionAlterConfig:        "Alter configuration",
	ActionUpdateOffset:       "Manage offsets",
	ActionDeleteOffset:       "Delete offsets",
	ActionRemoveMember:       "Remove member",
	ActionManagePartitions:   "Manage partitions",
	ActionDeleteRecords:      "Delete records",
	ActionManageMasking:      "Manage data masking",
	ActionInstallPlugin:      "Install plugins",
	ActionRemovePlugin:       "Remove plugins",
	ActionUnmask:             "View unmasked data",
	ActionProduce:            "Produce records",
	ActionElectLeader:        "Elect preferred leader",
	ActionElectUncleanLeader: "Elect unclean leader",
	ActionUpdateFeatures:     "Update cluster features",
	ActionExecute:            "Execute",
	ActionControlState:       "Control state",
	ActionPullQuery:          "Run pull queries",
	ActionPushQuery:          "Run push queries",
	ActionTerminate:          "Terminate queries",
}

func DescribePermission(permission Permission) PermissionDescriptor {
	resource := resourceDescriptors[permission.Resource]
	resourceLabel := resource.label
	if resourceLabel == "" {
		resourceLabel = string(permission.Resource)
	}
	category := resource.category
	if category == "" {
		category = "Other"
	}
	actionLabel := actionLabels[permission.Action]
	if actionLabel == "" {
		actionLabel = string(permission.Action)
	}
	return PermissionDescriptor{Category: category, ResourceLabel: resourceLabel, ActionLabel: actionLabel}
}
