package access

import "testing"

func TestBuiltinRolesAreVersionedCanonicalDefinitions(t *testing.T) {
	roles := BuiltinRoles()
	if len(roles) != 3 {
		t.Fatalf("builtin roles = %d, want 3", len(roles))
	}
	for _, role := range roles {
		if !role.Builtin || !role.ReadOnly || role.Version <= 0 {
			t.Fatalf("invalid builtin role metadata: %#v", role)
		}
		seen := map[Permission]bool{}
		for _, permission := range role.Permissions {
			if seen[permission] {
				t.Fatalf("duplicate permission in %s: %#v", role.ID, permission)
			}
			seen[permission] = true
		}
	}
	admin := roles[0]
	if RoleAllows(admin, Permission{ResourceNode, ActionElectUncleanLeader}) {
		t.Fatal("builtin admin must not gain unclean leader election")
	}
	if !RoleAllows(admin, Permission{ResourceUserAdmin, ActionUpdate}) {
		t.Fatal("builtin admin is missing user administration")
	}
	if !RoleAllows(admin, Permission{ResourceTopicData, ActionUnmask}) {
		t.Fatal("builtin admin is missing audited unmasked message access")
	}
	if RoleAllows(roles[1], Permission{ResourceTopicData, ActionUnmask}) {
		t.Fatal("builtin reader must not receive unmasked message access")
	}
	for _, permission := range []Permission{
		{ResourceKSQLDB, ActionRead},
		{ResourceKSQLDB, ActionPullQuery},
	} {
		if !RoleAllows(roles[1], permission) {
			t.Fatalf("builtin reader is missing existing safe ksqlDB access: %#v", permission)
		}
	}
	for _, permission := range []Permission{
		{ResourceKSQLDB, ActionPushQuery},
		{ResourceKSQLDB, ActionExecute},
		{ResourceKSQLDB, ActionTerminate},
	} {
		if RoleAllows(roles[1], permission) {
			t.Fatalf("builtin reader unexpectedly received ksqlDB mutation or stream access: %#v", permission)
		}
		if !RoleAllows(admin, permission) {
			t.Fatalf("builtin admin is missing ksqlDB operation: %#v", permission)
		}
	}
}
