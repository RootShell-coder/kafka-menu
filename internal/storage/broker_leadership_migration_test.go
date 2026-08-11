package storage

import (
	"strings"
	"testing"
)

func TestBrokerLeadershipMigrationAddsPersistedSnapshot(t *testing.T) {
	body, err := migrationFiles.ReadFile("migrations/postgres/051_broker_leadership_metrics.sql")
	if err != nil {
		t.Fatal(err)
	}
	for _, column := range []string{"leadership_available", "leader_count", "preferred_leader_count", "leadership_checked_at"} {
		if !strings.Contains(string(body), column) {
			t.Fatalf("migration is missing %s", column)
		}
	}
}
