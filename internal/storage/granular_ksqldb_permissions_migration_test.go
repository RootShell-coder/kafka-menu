package storage

import (
	"strings"
	"testing"
)

func TestGranularKSQLDBPermissionsMigrationPreservesReadAndRestrictsNewActions(t *testing.T) {
	body, err := migrationFiles.ReadFile("migrations/postgres/046_granular_ksqldb_permissions.sql")
	if err != nil {
		t.Fatalf("read migration: %v", err)
	}
	source := string(body)
	for _, action := range []string{"READ", "PULL_QUERY", "PUSH_QUERY", "TERMINATE"} {
		if !strings.Contains(source, `"action":"`+action+`"`) {
			t.Fatalf("migration does not include %s", action)
		}
	}
	if !strings.Contains(source, "id = 'admin'") || !strings.Contains(source, "kind = 'builtin'") {
		t.Fatal("new push and terminate permissions are not restricted to the builtin admin role")
	}
}
