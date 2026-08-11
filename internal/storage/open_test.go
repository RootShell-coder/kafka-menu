package storage

import (
	"context"
	"strings"
	"testing"
)

func TestDatabaseTargetFromURLSelectsPostgres(t *testing.T) {
	target, err := databaseTargetFromURL("postgres://kafkamenu:kafkamenu@postgres:5432/kafkamenu?sslmode=disable")
	if err != nil {
		t.Fatalf("database target: %v", err)
	}
	if target.Driver != postgresDriverName {
		t.Fatalf("driver = %q, want %s", target.Driver, postgresDriverName)
	}
}

func TestDatabaseTargetFromURLRejectsUnsupportedScheme(t *testing.T) {
	_, err := databaseTargetFromURL("sqlite:///tmp/kafkamenu.db")
	if err == nil || !strings.Contains(err.Error(), "PostgreSQL is required") {
		t.Fatalf("error = %v, want PostgreSQL requirement", err)
	}
}

func TestOpenDatabaseURLPostgresIntegration(t *testing.T) {
	dsn := postgresTestDSN(t)

	store, err := OpenDatabaseURL(context.Background(), dsn)
	if err != nil {
		t.Fatalf("open postgres database URL: %v", err)
	}
	defer store.Close()

	var count int
	if err := store.DB().QueryRow(`SELECT COUNT(*) FROM schema_migrations WHERE version = $1`, "001_init.sql").Scan(&count); err != nil {
		t.Fatalf("query schema migrations: %v", err)
	}
	if count != 1 {
		t.Fatalf("migration count = %d, want 1", count)
	}
}
