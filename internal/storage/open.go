package storage

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"strings"
)

const postgresDriverName = "pgx"

type databaseTarget struct {
	Driver string
	DSN    string
}

func OpenDatabaseURL(ctx context.Context, databaseURL string) (*Store, error) {
	target, err := databaseTargetFromURL(databaseURL)
	if err != nil {
		return nil, err
	}
	return openDatabase(ctx, target)
}

func openDatabase(ctx context.Context, target databaseTarget) (*Store, error) {
	db, err := sql.Open(target.Driver, target.DSN)
	if err != nil {
		return nil, fmt.Errorf("open PostgreSQL database: %w", err)
	}

	store := &Store{db: db}
	if err := store.db.PingContext(ctx); err != nil {
		_ = store.Close()
		return nil, fmt.Errorf("ping PostgreSQL database: %w", err)
	}

	if err := store.Migrate(ctx); err != nil {
		_ = store.Close()
		return nil, err
	}

	return store, nil
}

func databaseTargetFromURL(databaseURL string) (databaseTarget, error) {
	databaseURL = strings.TrimSpace(databaseURL)
	if databaseURL == "" {
		return databaseTarget{}, fmt.Errorf("database URL is required")
	}

	parsed, err := url.Parse(databaseURL)
	if err != nil {
		return databaseTarget{}, fmt.Errorf("parse database URL: %w", err)
	}

	switch strings.ToLower(parsed.Scheme) {
	case "postgres", "postgresql":
		return databaseTarget{Driver: postgresDriverName, DSN: databaseURL}, nil
	default:
		return databaseTarget{}, fmt.Errorf("unsupported database URL scheme %q; PostgreSQL is required", parsed.Scheme)
	}
}
