package access

import "testing"

func TestCapabilityPermissionMapping(t *testing.T) {
	tests := map[Capability]Permission{
		CapabilityTopicCreate:              {ResourceTopic, ActionCreate},
		CapabilityMessageRead:              {ResourceTopicData, ActionRead},
		CapabilityMessageMasking:           {ResourceTopicData, ActionManageMasking},
		CapabilityMessageUnmask:            {ResourceTopicData, ActionUnmask},
		CapabilityConsumerGroupOffsetReset: {ResourceConsumerGroup, ActionUpdateOffset},
		CapabilityKSQLDBExecute:            {ResourceKSQLDB, ActionExecute},
		CapabilityKSQLDBMetadataRead:       {ResourceKSQLDB, ActionRead},
		CapabilityKSQLDBPullQuery:          {ResourceKSQLDB, ActionPullQuery},
		CapabilityKSQLDBPushQuery:          {ResourceKSQLDB, ActionPushQuery},
		CapabilityKSQLDBTerminate:          {ResourceKSQLDB, ActionTerminate},
	}
	for capability, want := range tests {
		got, ok := PermissionForCapability(capability)
		if !ok || got != want {
			t.Fatalf("PermissionForCapability(%s) = %#v, %v; want %#v", capability, got, ok, want)
		}
	}
}

func TestRoleBindingUsesRegexClusterAndResourceScopes(t *testing.T) {
	binding := RoleBinding{RoleID: "topic-reader", ClusterPatterns: []string{`^prod-`}, ResourcePatterns: []string{`^orders\.`}}
	if err := binding.Validate(); err != nil {
		t.Fatal(err)
	}
	if !binding.Matches("prod-eu", "orders.created") {
		t.Fatal("expected binding to match")
	}
	if binding.Matches("dev", "orders.created") || binding.Matches("prod-eu", "payments") {
		t.Fatal("binding scope was not enforced")
	}
	if err := (RoleBinding{RoleID: "bad", ResourcePatterns: []string{"["}}).Validate(); err == nil {
		t.Fatal("invalid regex was accepted")
	}
}

func TestRoleBindingRegexEdgeCasesKeepEmptyScopeUnrestricted(t *testing.T) {
	unrestricted := RoleBinding{RoleID: "reader"}
	if err := unrestricted.Validate(); err != nil || !unrestricted.Matches("any-cluster", "any.resource") {
		t.Fatalf("empty scopes should match all targets: err=%v", err)
	}
	anchored := RoleBinding{RoleID: "reader", ClusterPatterns: []string{`^prod-[a-z]+$`}, ResourcePatterns: []string{`^(orders|payments)\.[0-9]+$`}}
	if !anchored.Matches("prod-eu", "orders.42") || anchored.Matches("prod-eu-extra", "orders.42") || anchored.Matches("prod-eu", "orders.latest") {
		t.Fatal("anchored alternation scope was evaluated incorrectly")
	}
}

func TestRoleAllowsResourceActionPair(t *testing.T) {
	role := Role{Permissions: []Permission{{ResourceTopic, ActionRead}, {ResourceTopicData, ActionRead}}}
	if !RoleAllows(role, Permission{ResourceTopicData, ActionRead}) {
		t.Fatal("role should allow topic data read")
	}
	if RoleAllows(role, Permission{ResourceTopicData, ActionProduce}) {
		t.Fatal("role unexpectedly allows produce")
	}
}

func TestPermissionCatalogUsesOperatorFacingGroupsAndLabels(t *testing.T) {
	tests := []struct {
		permission Permission
		category   string
		resource   string
		action     string
	}{
		{Permission{ResourceTopicData, ActionProduce}, "Kafka", "Topic data", "Produce records"},
		{Permission{ResourceACL, ActionCreate}, "Governance", "ACLs", "Create"},
		{Permission{ResourceSchema, ActionDelete}, "Platform", "Schema Registry", "Delete"},
		{Permission{ResourceUserAdmin, ActionUpdate}, "System", "User administration", "Update"},
	}
	for _, test := range tests {
		descriptor := DescribePermission(test.permission)
		if descriptor.Category != test.category || descriptor.ResourceLabel != test.resource || descriptor.ActionLabel != test.action {
			t.Errorf("DescribePermission(%+v) = %+v", test.permission, descriptor)
		}
	}
}

func TestLegacyAndUnknownPermissionPairsAreUnsupported(t *testing.T) {
	for _, permission := range []Permission{
		{Resource: "KAFKA_CONNECT", Action: ActionRead},
		{Resource: "GROUP", Action: "MANAGE"},
		{Resource: ResourceConnector, Action: "MANAGE"},
		{Resource: ResourceACL, Action: "MANAGE"},
		{Resource: ResourceSCRAM, Action: "MANAGE"},
		{Resource: ResourceQuota, Action: "MANAGE"},
		{Resource: ResourceSecret, Action: "MANAGE"},
		{Resource: ResourceSettings, Action: "MANAGE"},
		{Resource: ResourceCluster, Action: "MANAGE"},
		{Resource: ResourceUserAdmin, Action: "MANAGE"},
		{Resource: ResourceConnectCluster, Action: "MANAGE"},
		{Resource: ResourceTopic, Action: ActionExecute},
	} {
		if IsSupportedPermission(permission) {
			t.Errorf("legacy or unknown permission is supported: %+v", permission)
		}
	}
	for _, permission := range []Permission{
		{Resource: ResourceConnector, Action: ActionRead},
		{Resource: ResourceConnectCluster, Action: ActionRead},
		{Resource: ResourceConnector, Action: ActionCreate},
		{Resource: ResourceConnector, Action: ActionUpdate},
		{Resource: ResourceConnector, Action: ActionDelete},
		{Resource: ResourceConnector, Action: ActionControlState},
		{Resource: ResourceACL, Action: ActionCreate},
		{Resource: ResourceACL, Action: ActionDelete},
		{Resource: ResourceSCRAM, Action: ActionUpdate},
		{Resource: ResourceSCRAM, Action: ActionDelete},
		{Resource: ResourceQuota, Action: ActionUpdate},
		{Resource: ResourceQuota, Action: ActionDelete},
		{Resource: ResourceSecret, Action: ActionRead},
		{Resource: ResourceSecret, Action: ActionCreate},
		{Resource: ResourceSecret, Action: ActionUpdate},
		{Resource: ResourceSecret, Action: ActionDelete},
		{Resource: ResourceCluster, Action: ActionCreate},
		{Resource: ResourceCluster, Action: ActionUpdate},
		{Resource: ResourceCluster, Action: ActionDelete},
		{Resource: ResourceCluster, Action: ActionReadConfig},
		{Resource: ResourceCluster, Action: ActionAlterConfig},
		{Resource: ResourceUserAdmin, Action: ActionRead},
		{Resource: ResourceUserAdmin, Action: ActionCreate},
		{Resource: ResourceUserAdmin, Action: ActionUpdate},
		{Resource: ResourceUserAdmin, Action: ActionDelete},
	} {
		if !IsSupportedPermission(permission) {
			t.Errorf("canonical permission is unsupported: %+v", permission)
		}
	}
}
