package storage

import (
	"context"
	"database/sql"
	"fmt"
)

func (s *Store) SetSettingWithAudit(ctx context.Context, key, value string, event AuditEvent) error {
	if key == "" {
		return fmt.Errorf("setting key is required")
	}
	return s.withAudit(ctx, "audited setting update", event, func(tx *sql.Tx) error {
		return setSetting(ctx, tx, key, value)
	})
}

func (s *Store) SetSetting(ctx context.Context, key, value string) error {
	if key == "" {
		return fmt.Errorf("setting key is required")
	}

	return setSetting(ctx, s.db, key, value)
}

func (s *Store) GetSetting(ctx context.Context, key string) (string, error) {
	var value string
	err := s.db.QueryRowContext(ctx, fmt.Sprintf(`SELECT value FROM app_settings WHERE key = %s`, placeholder(1)), key).Scan(&value)
	if err == sql.ErrNoRows {
		return "", ErrNotFound
	}
	if err != nil {
		return "", fmt.Errorf("get setting %s: %w", key, err)
	}
	return value, nil
}

func setSetting(ctx context.Context, exec sqlExecutor, key, value string) error {
	_, err := exec.ExecContext(ctx, fmt.Sprintf(`
INSERT INTO app_settings(key, value, updated_at)
VALUES (%s)
ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
`, placeholders(3)), key, value, dbTimeNow())
	if err != nil {
		return fmt.Errorf("set setting %s: %w", key, err)
	}
	return nil
}
