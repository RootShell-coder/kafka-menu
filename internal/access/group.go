package access

import "sort"

type GroupKind string

const (
	GroupKindBuiltin GroupKind = "builtin"
	GroupKindCustom  GroupKind = "custom"
)

type GroupID string

const (
	GroupRoot  GroupID = "root"
	GroupAdmin GroupID = "admin"
	GroupUser  GroupID = "user"
	GroupGuest GroupID = "guest"
)

type Group struct {
	ID                GroupID
	Name              string
	Description       string
	Kind              GroupKind
	OwnerSource       string
	OwnerID           string
	ReadOnly          bool
	LocalOnly         bool
	DefinitionVersion int
	Grants            []CapabilityGrant
	RoleBindings      []RoleBinding
}

type CapabilityGrant struct {
	Capability            Capability
	ClusterIDs            []string
	ClusterPatterns       []string
	ResourcePatterns      []string
	TopicPatterns         []string
	ConsumerGroupPatterns []string
	SchemaSubjectPatterns []string
	KSQLDBObjectPatterns  []string
}

func BuiltinGroups() []Group {
	groups := []Group{
		builtinGroup(GroupRoot, "root", "Local root system administrators", true, adminGrants()),
		builtinGroup(GroupAdmin, "admin", "Kafka Menu administrators", false, adminGrants()),
		builtinGroup(GroupUser, "user", "Read-only Kafka operators with bounded message reads", false, userGrants()),
		builtinGroup(GroupGuest, "guest", "Read-only observers for safe metadata", false, guestGrants()),
	}
	groups[0].RoleBindings = []RoleBinding{{RoleID: "admin"}}
	groups[1].RoleBindings = []RoleBinding{{RoleID: "admin"}}
	groups[2].RoleBindings = []RoleBinding{{RoleID: "reader"}}
	groups[3].RoleBindings = []RoleBinding{{RoleID: "no-roles"}}
	return cloneGroups(groups)
}

func BuiltinGroup(id GroupID) (Group, bool) {
	for _, group := range BuiltinGroups() {
		if group.ID == id {
			return group, true
		}
	}
	return Group{}, false
}

func IsBuiltinGroupID(id GroupID) bool {
	_, ok := BuiltinGroup(id)
	return ok
}

func NewCustomGroup(id GroupID, name, description string, grants []CapabilityGrant) Group {
	return Group{
		ID:          id,
		Name:        name,
		Description: description,
		Kind:        GroupKindCustom,
		ReadOnly:    false,
		LocalOnly:   false,
		Grants:      cloneGrants(grants),
	}
}

func (g Group) Editable() bool {
	return g.Kind == GroupKindCustom && !g.ReadOnly
}

func builtinGroup(id GroupID, name, description string, localOnly bool, grants []CapabilityGrant) Group {
	return Group{
		ID:          id,
		Name:        name,
		Description: description,
		Kind:        GroupKindBuiltin,
		OwnerSource: "system",
		OwnerID:     "builtin",
		ReadOnly:    true,
		LocalOnly:   localOnly,
		Grants:      cloneGrants(grants),
	}
}

func adminGrants() []CapabilityGrant {
	capabilities := allCatalogCapabilities()
	filtered := capabilities[:0]
	for _, capability := range capabilities {
		if capability != CapabilityBrokerElectUncleanLeader {
			filtered = append(filtered, capability)
		}
	}
	return grantsForCapabilities(filtered...)
}

func userGrants() []CapabilityGrant {
	return grantsForCapabilities(
		CapabilityClusterView,
		CapabilityBrokerView,
		CapabilityTopicList,
		CapabilityTopicView,
		CapabilityTopicViewConfig,
		CapabilityMessageRead,
		CapabilityConsumerGroupView,
		CapabilitySchemaRegistryRead,
		CapabilityKSQLDBMetadataRead,
		CapabilityKSQLDBPullQuery,
		CapabilityKafkaConnectRead,
		CapabilityKafkaConnectClusterRead,
		CapabilitySettingsView,
	)
}

func guestGrants() []CapabilityGrant {
	return grantsForCapabilities(
		CapabilityClusterView,
		CapabilityBrokerView,
		CapabilityTopicList,
		CapabilityConsumerGroupView,
		CapabilitySchemaRegistryRead,
		CapabilityKSQLDBMetadataRead,
		CapabilityKSQLDBPullQuery,
		CapabilityKafkaConnectRead,
		CapabilityKafkaConnectClusterRead,
		CapabilitySettingsView,
	)
}

func grantsForCapabilities(capabilities ...Capability) []CapabilityGrant {
	normalized := append([]Capability(nil), capabilities...)
	sort.Slice(normalized, func(i, j int) bool {
		return normalized[i] < normalized[j]
	})
	grants := make([]CapabilityGrant, 0, len(normalized))
	for _, capability := range normalized {
		grants = append(grants, CapabilityGrant{Capability: capability})
	}
	return grants
}

func cloneGroups(groups []Group) []Group {
	cloned := make([]Group, 0, len(groups))
	for _, group := range groups {
		group.Grants = cloneGrants(group.Grants)
		cloned = append(cloned, group)
	}
	return cloned
}

func cloneGrants(grants []CapabilityGrant) []CapabilityGrant {
	cloned := make([]CapabilityGrant, 0, len(grants))
	for _, grant := range grants {
		grant.ClusterIDs = append([]string(nil), grant.ClusterIDs...)
		grant.ClusterPatterns = append([]string(nil), grant.ClusterPatterns...)
		grant.ResourcePatterns = append([]string(nil), grant.ResourcePatterns...)
		grant.TopicPatterns = append([]string(nil), grant.TopicPatterns...)
		grant.ConsumerGroupPatterns = append([]string(nil), grant.ConsumerGroupPatterns...)
		grant.SchemaSubjectPatterns = append([]string(nil), grant.SchemaSubjectPatterns...)
		grant.KSQLDBObjectPatterns = append([]string(nil), grant.KSQLDBObjectPatterns...)
		cloned = append(cloned, grant)
	}
	return cloned
}
