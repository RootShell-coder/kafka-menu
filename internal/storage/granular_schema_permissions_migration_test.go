package storage

import (
	"strings"
	"testing"
)

func TestGranularSchemaPermissionsMigrationExpandsLegacyActions(t *testing.T) {
	body, err := migrationFiles.ReadFile("migrations/postgres/045_granular_schema_permissions.sql")
	if err != nil {
		t.Fatalf("read migration: %v", err)
	}
	source := string(body)
	for _, action := range []string{"CREATE", "UPDATE_COMPATIBILITY", "DELETE_VERSION", "DELETE_SUBJECT"} {
		if !strings.Contains(source, `"action":"`+action+`"`) {
			t.Fatalf("migration does not include %s", action)
		}
	}
}
