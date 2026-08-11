package storage

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
)

func TestLegacyAccessGrantMigrationPreservesAssignmentAndScopes(t *testing.T) {
	store := openTestStore(t)
	defer store.Close()
	tx, err := store.DB().BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()

	if _, err := tx.Exec(`ALTER TABLE app_groups ADD COLUMN capability_grants_json TEXT NOT NULL DEFAULT '[]'`); err != nil {
		t.Fatal(err)
	}
	legacy := `[{
        "capability":"message.produce",
        "cluster_ids":["prod.eu"],
        "topic_patterns":["orders-*"]
    }]`
	if _, err := tx.Exec(`INSERT INTO app_groups
        (id,name,description,kind,role_bindings_json,readonly,created_at,updated_at,capability_grants_json)
        VALUES ('legacy-orders','Legacy orders','','custom','[]',false,now(),now(),$1)`, legacy); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO app_user_group_assignments
        (principal_source,principal_id,group_id) VALUES ('oidc:test','alice','legacy-orders')`); err != nil {
		t.Fatal(err)
	}

	body, err := migrationFiles.ReadFile("migrations/postgres/030_remove_legacy_access_grants.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(string(body)); err != nil {
		t.Fatalf("apply legacy access migration: %v", err)
	}

	var bindingsBody []byte
	if err := tx.QueryRow(`SELECT role_bindings_json FROM app_groups WHERE id='legacy-orders'`).Scan(&bindingsBody); err != nil {
		t.Fatal(err)
	}
	var bindings []AccessRoleBinding
	if err := json.Unmarshal(bindingsBody, &bindings); err != nil {
		t.Fatal(err)
	}
	if len(bindings) != 1 || len(bindings[0].ClusterPatterns) != 1 || bindings[0].ClusterPatterns[0] != `^prod\.eu$` || len(bindings[0].ResourcePatterns) != 1 || bindings[0].ResourcePatterns[0] != `^orders-.*$` {
		t.Fatalf("migrated bindings = %#v", bindings)
	}

	var resource, action, assignedGroup string
	if err := tx.QueryRow(`SELECT permissions_json->0->>'resource', permissions_json->0->>'action' FROM app_roles WHERE id=$1`, bindings[0].RoleID).Scan(&resource, &action); err != nil {
		t.Fatal(err)
	}
	if err := tx.QueryRow(`SELECT group_id FROM app_user_group_assignments WHERE principal_source='oidc:test' AND principal_id='alice'`).Scan(&assignedGroup); err != nil {
		t.Fatal(err)
	}
	if resource != "TOPIC_DATA" || action != "PRODUCE" || assignedGroup != "legacy-orders" {
		t.Fatalf("permission=%s/%s assignment=%s", resource, action, assignedGroup)
	}

	var backedUpGrants []byte
	if err := tx.QueryRow(`SELECT capability_grants_json FROM access_migration_030_backup_groups WHERE group_id='legacy-orders'`).Scan(&backedUpGrants); err != nil {
		t.Fatal(err)
	}
	var backup []map[string]any
	if err := json.Unmarshal(backedUpGrants, &backup); err != nil || len(backup) != 1 || backup[0]["capability"] != "message.produce" {
		t.Fatalf("backup=%s err=%v", backedUpGrants, err)
	}

	var legacyColumnCount int
	if err := tx.QueryRow(`SELECT count(*) FROM information_schema.columns WHERE table_schema='public' AND table_name='app_groups' AND column_name='capability_grants_json'`).Scan(&legacyColumnCount); err != nil {
		t.Fatal(err)
	}
	if legacyColumnCount != 0 {
		t.Fatal("legacy capability_grants_json column still exists")
	}

	rollbackBody, err := os.ReadFile("../../docs/sql/access-model-rollback-030.sql")
	if err != nil {
		t.Fatal(err)
	}
	rollbackSQL := strings.TrimSpace(string(rollbackBody))
	rollbackSQL = strings.TrimSpace(strings.TrimPrefix(rollbackSQL, "BEGIN;"))
	rollbackSQL = strings.TrimSpace(strings.TrimSuffix(rollbackSQL, "COMMIT;"))
	if _, err := tx.Exec(rollbackSQL); err != nil {
		t.Fatalf("rollback legacy access migration: %v", err)
	}
	var restoredGrants, restoredBindings []byte
	if err := tx.QueryRow(`SELECT capability_grants_json, role_bindings_json FROM app_groups WHERE id='legacy-orders'`).Scan(&restoredGrants, &restoredBindings); err != nil {
		t.Fatal(err)
	}
	var migratedRoleCount int
	if err := tx.QueryRow(`SELECT count(*) FROM app_roles WHERE id=$1`, bindings[0].RoleID).Scan(&migratedRoleCount); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(restoredGrants), `"capability": "message.produce"`) || string(restoredBindings) != "[]" || migratedRoleCount != 0 {
		t.Fatalf("rollback grants=%s bindings=%s migrated_roles=%d", restoredGrants, restoredBindings, migratedRoleCount)
	}
	if err := tx.QueryRow(`SELECT group_id FROM app_user_group_assignments WHERE principal_source='oidc:test' AND principal_id='alice'`).Scan(&assignedGroup); err != nil || assignedGroup != "legacy-orders" {
		t.Fatalf("rollback assignment=%q err=%v", assignedGroup, err)
	}
}
