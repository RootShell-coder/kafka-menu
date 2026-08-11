package storage

import (
	"os"
	"strings"
	"testing"
)

func postgresTestDSN(t *testing.T) string {
	t.Helper()
	dsn := strings.TrimSpace(os.Getenv("POSTGRES_TEST_DATABASE_URL"))
	if dsn != "" {
		return dsn
	}
	if strings.EqualFold(strings.TrimSpace(os.Getenv("POSTGRES_TESTS_REQUIRED")), "true") || strings.TrimSpace(os.Getenv("CI")) != "" {
		t.Fatal("POSTGRES_TEST_DATABASE_URL is required for PostgreSQL integration tests")
	}
	t.Skip("POSTGRES_TEST_DATABASE_URL is not set")
	return ""
}
