package storage

import (
	"context"
	"encoding/json"
	"testing"
)

func TestGranularUserAdminPermissionMigrationPreservesLifecycle(t *testing.T) {
	store := openTestStore(t)
	defer store.Close()
	tx, err := store.DB().BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`INSERT INTO app_roles
        (id,name,description,kind,permissions_json,readonly,created_at,updated_at)
        VALUES ('legacy-users','Legacy Users','','custom','[{"resource":"USER_ADMIN","action":"MANAGE"}]',false,now(),now())`); err != nil {
		t.Fatal(err)
	}
	body, err := migrationFiles.ReadFile("migrations/postgres/039_granular_user_admin_permissions.sql")
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := tx.Exec(string(body)); err != nil {
			t.Fatalf("apply user admin permission migration: %v", err)
		}
	}
	var stored []byte
	if err := tx.QueryRow(`SELECT permissions_json FROM app_roles WHERE id='legacy-users'`).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	var got []AccessPermission
	if err := json.Unmarshal(stored, &got); err != nil {
		t.Fatal(err)
	}
	want := []AccessPermission{
		{Resource: "USER_ADMIN", Action: "READ"}, {Resource: "USER_ADMIN", Action: "CREATE"},
		{Resource: "USER_ADMIN", Action: "UPDATE"}, {Resource: "USER_ADMIN", Action: "DELETE"},
	}
	if len(got) != len(want) {
		t.Fatalf("permissions = %#v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("permission %d = %#v, want %#v", i, got[i], want[i])
		}
	}
}
