package access

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
)

type Resource string
type Action string

const (
	ResourceCluster        Resource = "CLUSTER"
	ResourceNode           Resource = "NODE"
	ResourceTopic          Resource = "TOPIC"
	ResourceTopicData      Resource = "TOPIC_DATA"
	ResourceConsumerGroup  Resource = "CONSUMER_GROUP"
	ResourceACL            Resource = "ACL"
	ResourceSCRAM          Resource = "SCRAM"
	ResourceQuota          Resource = "QUOTA"
	ResourceSchema         Resource = "SCHEMA"
	ResourceKSQLDB         Resource = "KSQLDB"
	ResourceConnectCluster Resource = "CONNECT_CLUSTER"
	ResourceConnector      Resource = "CONNECTOR"
	ResourceAudit          Resource = "AUDIT"
	ResourceSettings       Resource = "SETTINGS"
	ResourceSecret         Resource = "SECRET"
	ResourceUserAdmin      Resource = "USER_ADMIN"
)

const (
	ActionRead                Action = "READ"
	ActionCreate              Action = "CREATE"
	ActionUpdate              Action = "UPDATE"
	ActionDelete              Action = "DELETE"
	ActionReadConfig          Action = "READ_CONFIG"
	ActionAlterConfig         Action = "ALTER_CONFIG"
	ActionUpdateOffset        Action = "UPDATE_OFFSET"
	ActionDeleteOffset        Action = "DELETE_OFFSET"
	ActionRemoveMember        Action = "REMOVE_MEMBER"
	ActionManagePartitions    Action = "MANAGE_PARTITIONS"
	ActionDeleteRecords       Action = "DELETE_RECORDS"
	ActionManageMasking       Action = "MANAGE_MASKING"
	ActionUnmask              Action = "UNMASK"
	ActionProduce             Action = "PRODUCE"
	ActionElectLeader         Action = "ELECT_LEADER"
	ActionElectUncleanLeader  Action = "ELECT_UNCLEAN_LEADER"
	ActionUpdateFeatures      Action = "UPDATE_FEATURES"
	ActionExecute             Action = "EXECUTE"
	ActionControlState        Action = "CONTROL_STATE"
	ActionUpdateCompatibility Action = "UPDATE_COMPATIBILITY"
	ActionDeleteVersion       Action = "DELETE_VERSION"
	ActionDeleteSubject       Action = "DELETE_SUBJECT"
	ActionPullQuery           Action = "PULL_QUERY"
	ActionPushQuery           Action = "PUSH_QUERY"
	ActionTerminate           Action = "TERMINATE"
	ActionInstallPlugin       Action = "INSTALL_PLUGIN"
	ActionRemovePlugin        Action = "REMOVE_PLUGIN"
)

type Permission struct {
	Resource Resource
	Action   Action
}
type Role struct {
	ID, Name, Description string
	Builtin, ReadOnly     bool
	Version               int
	Permissions           []Permission
}
type RoleBinding struct {
	RoleID                            string
	ClusterPatterns, ResourcePatterns []string
}
type PolicyGroup struct {
	ID, Name, Description        string
	Builtin, ReadOnly, LocalOnly bool
	Bindings                     []RoleBinding
}

var capabilityPermissions = map[Capability]Permission{
	CapabilityClusterView: {ResourceCluster, ActionRead}, CapabilityClusterCreate: {ResourceCluster, ActionCreate},
	CapabilityClusterUpdate: {ResourceCluster, ActionUpdate}, CapabilityClusterDelete: {ResourceCluster, ActionDelete},
	CapabilityClusterReadConfig: {ResourceCluster, ActionReadConfig}, CapabilityClusterImport: {ResourceCluster, ActionAlterConfig},
	CapabilityBrokerView: {ResourceNode, ActionRead}, CapabilityBrokerAlterConfig: {ResourceNode, ActionAlterConfig},
	CapabilityBrokerElectLeader: {ResourceNode, ActionElectLeader}, CapabilityBrokerElectUncleanLeader: {ResourceNode, ActionElectUncleanLeader},
	CapabilityClusterUpdateFeatures: {ResourceCluster, ActionUpdateFeatures}, CapabilityTopicList: {ResourceTopic, ActionRead},
	CapabilityTopicView: {ResourceTopic, ActionRead}, CapabilityTopicViewConfig: {ResourceTopic, ActionReadConfig},
	CapabilityTopicCreate: {ResourceTopic, ActionCreate}, CapabilityTopicDelete: {ResourceTopic, ActionDelete},
	CapabilityTopicAlterConfig: {ResourceTopic, ActionAlterConfig}, CapabilityTopicManagePartitions: {ResourceTopic, ActionManagePartitions},
	CapabilityTopicDeleteRecords: {ResourceTopicData, ActionDeleteRecords}, CapabilityMessageRead: {ResourceTopicData, ActionRead},
	CapabilityMessageMasking: {ResourceTopicData, ActionManageMasking}, CapabilityMessageUnmask: {ResourceTopicData, ActionUnmask},
	CapabilityMessageProduce: {ResourceTopicData, ActionProduce}, CapabilityConsumerGroupView: {ResourceConsumerGroup, ActionRead},
	CapabilityConsumerGroupOffsetReset: {ResourceConsumerGroup, ActionUpdateOffset}, CapabilityConsumerGroupDelete: {ResourceConsumerGroup, ActionDelete},
	CapabilityConsumerGroupRemoveMember: {ResourceConsumerGroup, ActionRemoveMember}, CapabilityACLView: {ResourceACL, ActionRead},
	CapabilityACLCreate: {ResourceACL, ActionCreate}, CapabilityACLDelete: {ResourceACL, ActionDelete}, CapabilitySCRAMView: {ResourceSCRAM, ActionRead},
	CapabilitySCRAMUpdate: {ResourceSCRAM, ActionUpdate}, CapabilitySCRAMDelete: {ResourceSCRAM, ActionDelete},
	CapabilityQuotaView: {ResourceQuota, ActionRead}, CapabilityQuotaUpdate: {ResourceQuota, ActionUpdate}, CapabilityQuotaDelete: {ResourceQuota, ActionDelete},
	CapabilitySchemaRegistryRead: {ResourceSchema, ActionRead}, CapabilitySchemaRegistryCreate: {ResourceSchema, ActionCreate},
	CapabilitySchemaRegistryUpdateCompatibility: {ResourceSchema, ActionUpdateCompatibility},
	CapabilitySchemaRegistryDeleteVersion:       {ResourceSchema, ActionDeleteVersion}, CapabilitySchemaRegistryDeleteSubject: {ResourceSchema, ActionDeleteSubject},
	CapabilityKSQLDBMetadataRead: {ResourceKSQLDB, ActionRead},
	CapabilityKSQLDBPullQuery:    {ResourceKSQLDB, ActionPullQuery},
	CapabilityKSQLDBPushQuery:    {ResourceKSQLDB, ActionPushQuery},
	CapabilityKSQLDBExecute:      {ResourceKSQLDB, ActionExecute},
	CapabilityKSQLDBTerminate:    {ResourceKSQLDB, ActionTerminate}, CapabilityAuditView: {ResourceAudit, ActionRead},
	CapabilityKafkaConnectRead: {ResourceConnector, ActionRead}, CapabilityKafkaConnectClusterRead: {ResourceConnectCluster, ActionRead},
	CapabilityKafkaConnectCreate: {ResourceConnector, ActionCreate},
	CapabilityKafkaConnectUpdate: {ResourceConnector, ActionUpdate}, CapabilityKafkaConnectDelete: {ResourceConnector, ActionDelete},
	CapabilityKafkaConnectControlState:  {ResourceConnector, ActionControlState},
	CapabilityKafkaConnectManageOffsets: {ResourceConnector, ActionUpdateOffset},
	CapabilityKafkaConnectInstallPlugin: {ResourceConnectCluster, ActionInstallPlugin},
	CapabilityKafkaConnectRemovePlugin:  {ResourceConnectCluster, ActionRemovePlugin},
	CapabilitySettingsView:              {ResourceSettings, ActionRead}, CapabilitySecretRead: {ResourceSecret, ActionRead},
	CapabilitySecretCreate: {ResourceSecret, ActionCreate}, CapabilitySecretUpdate: {ResourceSecret, ActionUpdate},
	CapabilitySecretDelete: {ResourceSecret, ActionDelete}, CapabilityUserAdminRead: {ResourceUserAdmin, ActionRead},
	CapabilityUserAdminCreate: {ResourceUserAdmin, ActionCreate}, CapabilityUserAdminUpdate: {ResourceUserAdmin, ActionUpdate},
	CapabilityUserAdminDelete: {ResourceUserAdmin, ActionDelete},
}

func PermissionForCapability(capability Capability) (Permission, bool) {
	permission, ok := capabilityPermissions[capability]
	return permission, ok
}

func CapabilitiesForPermission(permission Permission) []Capability {
	capabilities := make([]Capability, 0)
	for capability, candidate := range capabilityPermissions {
		if candidate == permission {
			capabilities = append(capabilities, capability)
		}
	}
	sort.Slice(capabilities, func(i, j int) bool { return capabilities[i] < capabilities[j] })
	return capabilities
}

func IsSupportedPermission(permission Permission) bool {
	return len(CapabilitiesForPermission(permission)) > 0
}

func (b RoleBinding) Validate() error {
	if strings.TrimSpace(b.RoleID) == "" {
		return fmt.Errorf("role id is required")
	}
	for _, pattern := range append(append([]string{}, b.ClusterPatterns...), b.ResourcePatterns...) {
		if _, err := regexp.Compile(pattern); err != nil {
			return fmt.Errorf("invalid scope pattern %q: %w", pattern, err)
		}
	}
	return nil
}

func (b RoleBinding) Matches(cluster, resource string) bool {
	return matchesRegexpScope(b.ClusterPatterns, cluster) && matchesRegexpScope(b.ResourcePatterns, resource)
}

func matchesRegexpScope(patterns []string, value string) bool {
	if len(patterns) == 0 {
		return true
	}
	for _, pattern := range patterns {
		if matched, err := regexp.MatchString(pattern, value); err == nil && matched {
			return true
		}
	}
	return false
}

func RoleAllows(role Role, permission Permission) bool {
	for _, item := range role.Permissions {
		if item == permission {
			return true
		}
	}
	return false
}

func SortPermissions(permissions []Permission) {
	sort.Slice(permissions, func(i, j int) bool {
		if permissions[i].Resource == permissions[j].Resource {
			return permissions[i].Action < permissions[j].Action
		}
		return permissions[i].Resource < permissions[j].Resource
	})
}
