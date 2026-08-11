package storage

import (
	"context"
	"encoding/json"
	"testing"
)

func TestCanonicalAccessResourceMigrationPreservesPermissionsAndBindings(t *testing.T) {
	store := openTestStore(t)
	defer store.Close()
	tx, err := store.DB().BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()

	legacyPermissions := `[
        {"resource":"KAFKA_CONNECT","action":"READ"},
        {"resource":"KAFKA_CONNECT","action":"MANAGE"},
        {"resource":"GROUP","action":"MANAGE"},
        {"resource":"TOPIC","action":"READ"}
    ]`
	if _, err := tx.Exec(`INSERT INTO app_roles
        (id,name,description,kind,permissions_json,readonly,created_at,updated_at)
        VALUES ('legacy-platform','Legacy platform','','custom',$1,false,now(),now())`, legacyPermissions); err != nil {
		t.Fatal(err)
	}
	bindings := `[{
        "role_id":"legacy-platform",
        "cluster_patterns":["^prod$"],
        "resource_patterns":["^orders$"]
    }]`
	if _, err := tx.Exec(`INSERT INTO app_groups
        (id,name,description,kind,role_bindings_json,readonly,created_at,updated_at)
        VALUES ('legacy-platform-group','Legacy platform group','','custom',$1,false,now(),now())`, bindings); err != nil {
		t.Fatal(err)
	}

	body, err := migrationFiles.ReadFile("migrations/postgres/034_canonical_access_resources.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(string(body)); err != nil {
		t.Fatalf("apply canonical resource migration: %v", err)
	}
	if _, err := tx.Exec(string(body)); err != nil {
		t.Fatalf("reapply canonical resource migration: %v", err)
	}

	var permissionsBody, bindingsBody []byte
	if err := tx.QueryRow(`SELECT permissions_json FROM app_roles WHERE id='legacy-platform'`).Scan(&permissionsBody); err != nil {
		t.Fatal(err)
	}
	if err := tx.QueryRow(`SELECT role_bindings_json FROM app_groups WHERE id='legacy-platform-group'`).Scan(&bindingsBody); err != nil {
		t.Fatal(err)
	}
	var permissions []AccessPermission
	var migratedBindings []AccessRoleBinding
	if err := json.Unmarshal(permissionsBody, &permissions); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(bindingsBody, &migratedBindings); err != nil {
		t.Fatal(err)
	}
	want := []AccessPermission{
		{Resource: "CONNECTOR", Action: "READ"},
		{Resource: "CONNECTOR", Action: "MANAGE"},
		{Resource: "USER_ADMIN", Action: "MANAGE"},
		{Resource: "TOPIC", Action: "READ"},
	}
	if len(permissions) != len(want) {
		t.Fatalf("permissions = %#v", permissions)
	}
	for i := range want {
		if permissions[i] != want[i] {
			t.Fatalf("permission %d = %#v, want %#v", i, permissions[i], want[i])
		}
	}
	if len(migratedBindings) != 1 || migratedBindings[0].RoleID != "legacy-platform" || migratedBindings[0].ClusterPatterns[0] != "^prod$" || migratedBindings[0].ResourcePatterns[0] != "^orders$" {
		t.Fatalf("bindings changed: %#v", migratedBindings)
	}
}
