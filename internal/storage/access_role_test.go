package storage

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestValidateAccessRole(t *testing.T) {
	valid := AccessRole{ID: "topic-reader", Name: "Topic reader", Kind: "custom", Permissions: []AccessPermission{{Resource: "TOPIC", Action: "READ"}}}
	if err := validateAccessRole(valid); err != nil {
		t.Fatalf("valid role: %v", err)
	}
	for name, role := range map[string]AccessRole{
		"missing id":       {Name: "Reader", Kind: "custom"},
		"bad kind":         {ID: "reader", Name: "Reader", Kind: "external"},
		"mutable builtin":  {ID: "reader", Name: "Reader", Kind: "builtin"},
		"empty permission": {ID: "reader", Name: "Reader", Kind: "custom", Permissions: []AccessPermission{{Resource: "TOPIC"}}},
	} {
		t.Run(name, func(t *testing.T) {
			if err := validateAccessRole(role); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}

func TestAccessRolePermissionsJSONShape(t *testing.T) {
	body, err := json.Marshal([]AccessPermission{{Resource: "TOPIC_DATA", Action: "PRODUCE"}})
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != `[{"resource":"TOPIC_DATA","action":"PRODUCE"}]` {
		t.Fatalf("permissions JSON = %s", body)
	}
}

func TestAccessGroupRoleBindingsValidateRegexScopes(t *testing.T) {
	group := AccessGroup{ID: "orders", Name: "Orders", Kind: "custom", RoleBindings: []AccessRoleBinding{{RoleID: "reader", ClusterPatterns: []string{`^prod-`}, ResourcePatterns: []string{`^orders\.`}}}}
	if err := validateAccessGroup(group); err != nil {
		t.Fatalf("valid scoped group: %v", err)
	}
	group.RoleBindings[0].ResourcePatterns = []string{"["}
	if err := validateAccessGroup(group); err == nil || !strings.Contains(err.Error(), "invalid access group scope pattern") {
		t.Fatalf("invalid regex error = %v", err)
	}
}

func TestNormalizeAccessGroupUsesExplicitNoRolesFallback(t *testing.T) {
	group := normalizeAccessGroup(AccessGroup{ID: "empty", Name: "Empty"})
	if group.OwnerSource != "system" || group.OwnerID != "legacy" {
		t.Fatalf("owner = %s:%s", group.OwnerSource, group.OwnerID)
	}
	if len(group.RoleBindings) != 1 || group.RoleBindings[0].RoleID != "no-roles" {
		t.Fatalf("bindings = %#v", group.RoleBindings)
	}
}

func TestAccessGroupCombinesScopePatternsPerRole(t *testing.T) {
	group := normalizeAccessGroup(AccessGroup{ID: "orders", Name: "Orders", RoleBindings: []AccessRoleBinding{
		{RoleID: " reader ", ClusterPatterns: []string{" ^prod$ ", "^prod$", ""}, ResourcePatterns: []string{"^orders\\.", "^orders\\."}},
	}})
	if got := group.RoleBindings[0].ClusterPatterns; len(got) != 1 || got[0] != "^prod$" {
		t.Fatalf("cluster patterns = %#v", got)
	}
	if got := group.RoleBindings[0].ResourcePatterns; len(got) != 1 || got[0] != `^orders\.` {
		t.Fatalf("resource patterns = %#v", got)
	}
	duplicate := AccessGroup{ID: "duplicate", Name: "Duplicate", Kind: "custom", RoleBindings: []AccessRoleBinding{{RoleID: "reader"}, {RoleID: "reader"}}}
	if err := validateAccessGroup(duplicate); err == nil || !strings.Contains(err.Error(), "more than one binding") {
		t.Fatalf("duplicate role error = %v", err)
	}
}
