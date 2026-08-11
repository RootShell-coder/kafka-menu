package storage

import (
	"context"
	"encoding/json"
	"testing"
)

func TestGranularSecretPermissionMigrationDropsUnusedSettingsManage(t *testing.T) {
	store := openTestStore(t)
	defer store.Close()
	tx, err := store.DB().BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()

	permissions := `[{"resource":"SETTINGS","action":"READ"},{"resource":"SETTINGS","action":"MANAGE"},{"resource":"SECRET","action":"MANAGE"}]`
	if _, err := tx.Exec(`INSERT INTO app_roles
        (id,name,description,kind,permissions_json,readonly,created_at,updated_at)
        VALUES ('legacy-secret','Legacy Secret','','custom',$1,false,now(),now())`, permissions); err != nil {
		t.Fatal(err)
	}
	body, err := migrationFiles.ReadFile("migrations/postgres/037_granular_secret_permissions.sql")
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := tx.Exec(string(body)); err != nil {
			t.Fatalf("apply secret permission migration: %v", err)
		}
	}

	var stored []byte
	if err := tx.QueryRow(`SELECT permissions_json FROM app_roles WHERE id='legacy-secret'`).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	var got []AccessPermission
	if err := json.Unmarshal(stored, &got); err != nil {
		t.Fatal(err)
	}
	want := []AccessPermission{
		{Resource: "SETTINGS", Action: "READ"},
		{Resource: "SECRET", Action: "READ"},
		{Resource: "SECRET", Action: "CREATE"},
		{Resource: "SECRET", Action: "UPDATE"},
		{Resource: "SECRET", Action: "DELETE"},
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
