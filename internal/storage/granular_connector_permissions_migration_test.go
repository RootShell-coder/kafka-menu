package storage

import (
	"context"
	"encoding/json"
	"testing"
)

func TestGranularConnectorPermissionMigrationPreservesEffectiveOperations(t *testing.T) {
	store := openTestStore(t)
	defer store.Close()
	tx, err := store.DB().BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()

	permissions := `[{"resource":"KAFKA_CONNECT","action":"READ"},{"resource":"KAFKA_CONNECT","action":"MANAGE"}]`
	if _, err := tx.Exec(`INSERT INTO app_roles
        (id,name,description,kind,permissions_json,readonly,created_at,updated_at)
        VALUES ('legacy-connect','Legacy Connect','','custom',$1,false,now(),now())`, permissions); err != nil {
		t.Fatal(err)
	}

	for _, name := range []string{
		"migrations/postgres/034_canonical_access_resources.sql",
		"migrations/postgres/035_granular_connector_permissions.sql",
		"migrations/postgres/035_granular_connector_permissions.sql",
	} {
		body, err := migrationFiles.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(string(body)); err != nil {
			t.Fatalf("apply %s: %v", name, err)
		}
	}

	var body []byte
	if err := tx.QueryRow(`SELECT permissions_json FROM app_roles WHERE id='legacy-connect'`).Scan(&body); err != nil {
		t.Fatal(err)
	}
	var got []AccessPermission
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	want := []AccessPermission{
		{Resource: "CONNECT_CLUSTER", Action: "READ"},
		{Resource: "CONNECTOR", Action: "READ"},
		{Resource: "CONNECTOR", Action: "CREATE"},
		{Resource: "CONNECTOR", Action: "UPDATE"},
		{Resource: "CONNECTOR", Action: "DELETE"},
		{Resource: "CONNECTOR", Action: "CONTROL_STATE"},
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
