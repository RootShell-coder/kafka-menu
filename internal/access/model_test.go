package access

import "testing"

func TestBuiltinGroupsExposeFixedDefaults(t *testing.T) {
	groups := BuiltinGroups()
	if len(groups) != 4 {
		t.Fatalf("builtin group count = %d, want 4", len(groups))
	}

	for _, id := range []GroupID{GroupRoot, GroupAdmin, GroupUser, GroupGuest} {
		group, ok := BuiltinGroup(id)
		if !ok {
			t.Fatalf("missing builtin group %q", id)
		}
		if group.Kind != GroupKindBuiltin || !group.ReadOnly || group.Editable() {
			t.Fatalf("builtin group %q is mutable: %#v", id, group)
		}
	}

	root, _ := BuiltinGroup(GroupRoot)
	if !root.LocalOnly {
		t.Fatal("root group must be local-only")
	}
	admin, _ := BuiltinGroup(GroupAdmin)
	if admin.LocalOnly {
		t.Fatal("admin group must not be local-only")
	}
}

func TestRootAndAdminHaveSameCapabilities(t *testing.T) {
	root, _ := BuiltinGroup(GroupRoot)
	admin, _ := BuiltinGroup(GroupAdmin)

	rootAccess := NewEffectiveAccess(root)
	adminAccess := NewEffectiveAccess(admin)
	for _, info := range CapabilityCatalog() {
		if rootAccess.Has(info.Capability) != adminAccess.Has(info.Capability) {
			t.Fatalf("root/admin mismatch for capability %s", info.Capability)
		}
	}
}

func TestStage15CapabilitiesAreNarrowWritableOperations(t *testing.T) {
	for _, capability := range []Capability{
		CapabilityTopicDeleteRecords,
		CapabilityConsumerGroupRemoveMember,
		CapabilityBrokerAlterConfig,
		CapabilityBrokerElectLeader,
		CapabilityBrokerElectUncleanLeader,
		CapabilityClusterUpdateFeatures,
	} {
		info, ok := LookupCapability(capability)
		if !ok || !info.RequiresWritableCluster || !info.Dangerous {
			t.Fatalf("stage 15 capability %q metadata = %#v, found=%v", capability, info, ok)
		}
	}
}

func TestBuiltinGroupCapabilityBoundaries(t *testing.T) {
	guest, _ := BuiltinGroup(GroupGuest)
	user, _ := BuiltinGroup(GroupUser)
	admin, _ := BuiltinGroup(GroupAdmin)

	guestAccess := NewEffectiveAccess(guest)
	if guestAccess.Has(CapabilityMessageRead) {
		t.Fatal("guest must not read messages")
	}
	if guestAccess.Has(CapabilityAuditView) {
		t.Fatal("guest must not view audit")
	}

	userAccess := NewEffectiveAccess(user)
	if !userAccess.Has(CapabilityMessageRead) {
		t.Fatal("user must read bounded message batches")
	}
	if userAccess.Has(CapabilityAuditView) {
		t.Fatal("user audit access must stay disabled")
	}

	adminAccess := NewEffectiveAccess(admin)
	if !adminAccess.Has(CapabilityUserAdminUpdate) || !adminAccess.Has(CapabilityTopicDelete) {
		t.Fatal("admin must have standard administrator capabilities")
	}
	if adminAccess.Has(CapabilityBrokerElectUncleanLeader) {
		t.Fatal("unclean leader election must require an explicit custom-group grant")
	}
}

func TestCustomGroupScopeMatchesTarget(t *testing.T) {
	group := NewCustomGroup("custom-orders", "Orders", "orders only", []CapabilityGrant{{
		Capability:    CapabilityTopicView,
		ClusterIDs:    []string{"prod"},
		TopicPatterns: []string{"orders-*"},
	}})
	access := NewEffectiveAccess(group)

	allowed := access.Evaluate(EvaluationRequest{
		Capability: CapabilityTopicView,
		Target:     Target{ClusterID: "prod", Topic: "orders-created"},
	})
	if !allowed.Allowed {
		t.Fatalf("expected scoped access to match, got %s: %s", allowed.Code, allowed.Reason)
	}

	denied := access.Evaluate(EvaluationRequest{
		Capability: CapabilityTopicView,
		Target:     Target{ClusterID: "prod", Topic: "payments"},
	})
	if denied.Allowed || denied.Code != "scope_denied" {
		t.Fatalf("expected scope denial, got %#v", denied)
	}
}

func TestEmptyScopeMeansAllTargets(t *testing.T) {
	group := NewCustomGroup("custom-all-topics", "All Topics", "all topics", []CapabilityGrant{{
		Capability: CapabilityTopicView,
	}})
	decision := NewEffectiveAccess(group).Evaluate(EvaluationRequest{
		Capability: CapabilityTopicView,
		Target:     Target{ClusterID: "any", Topic: "payments"},
	})
	if !decision.Allowed {
		t.Fatalf("expected empty scope to allow all targets, got %#v", decision)
	}
}

func TestWritableCapabilityRequiresWritableCluster(t *testing.T) {
	admin, _ := BuiltinGroup(GroupAdmin)
	decision := NewEffectiveAccess(admin).Evaluate(EvaluationRequest{
		Capability:    CapabilityTopicDelete,
		Target:        Target{ClusterID: "prod", Topic: "orders"},
		ClusterPolicy: ClusterPolicy{ReadOnly: true, CredentialsMode: CredentialsModeReadWrite},
	})
	if decision.Allowed || decision.Code != "cluster_readonly" {
		t.Fatalf("expected cluster_readonly denial, got %#v", decision)
	}
}

func TestWritableCapabilityRequiresReadWriteCredentials(t *testing.T) {
	admin, _ := BuiltinGroup(GroupAdmin)
	decision := NewEffectiveAccess(admin).Evaluate(EvaluationRequest{
		Capability:    CapabilityMessageProduce,
		Target:        Target{ClusterID: "prod", Topic: "orders"},
		ClusterPolicy: ClusterPolicy{CredentialsMode: CredentialsModeReadOnly},
	})
	if decision.Allowed || decision.Code != "credentials_readonly" {
		t.Fatalf("expected credentials_readonly denial, got %#v", decision)
	}
}

func TestUnknownCapabilityIsDenied(t *testing.T) {
	admin, _ := BuiltinGroup(GroupAdmin)
	decision := NewEffectiveAccess(admin).Evaluate(EvaluationRequest{Capability: Capability("does.not.exist")})
	if decision.Allowed || decision.Code != "unknown_capability" {
		t.Fatalf("expected unknown capability denial, got %#v", decision)
	}
}
