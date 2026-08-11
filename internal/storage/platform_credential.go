package storage

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

type PlatformCredential struct {
	Ref         string
	AuthType    string
	Username    string
	Password    string
	BearerToken string
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

func LocalPlatformCredentialRef(endpointID string) string {
	return "postgres:platform/" + strings.TrimSpace(endpointID)
}

func IsLocalPlatformCredentialRef(ref string) bool {
	return strings.HasPrefix(strings.TrimSpace(ref), "postgres:platform/")
}

func (s *Store) GetPlatformCredential(ctx context.Context, ref string) (PlatformCredential, error) {
	return getPlatformCredential(ctx, s.db, ref)
}

func getPlatformCredential(ctx context.Context, query sqlQueryExecutor, ref string) (PlatformCredential, error) {
	row := query.QueryRowContext(ctx, `SELECT ref, auth_type, username, password, bearer_token, created_at, updated_at
FROM platform_endpoint_credentials WHERE ref = $1`, strings.TrimSpace(ref))
	var credential PlatformCredential
	var createdAt, updatedAt any
	if err := row.Scan(&credential.Ref, &credential.AuthType, &credential.Username, &credential.Password, &credential.BearerToken, &createdAt, &updatedAt); err != nil {
		if err == sql.ErrNoRows {
			return PlatformCredential{}, ErrNotFound
		}
		return PlatformCredential{}, fmt.Errorf("get platform endpoint credential: %w", err)
	}
	credential.CreatedAt = parseDBTime(createdAt)
	credential.UpdatedAt = parseDBTime(updatedAt)
	return credential, nil
}

func upsertPlatformCredential(ctx context.Context, exec sqlExecutor, credential PlatformCredential) error {
	if err := validatePlatformCredential(credential); err != nil {
		return err
	}
	now := dbTimeNow()
	_, err := exec.ExecContext(ctx, `INSERT INTO platform_endpoint_credentials
(ref, auth_type, username, password, bearer_token, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $6)
ON CONFLICT(ref) DO UPDATE SET auth_type=excluded.auth_type, username=excluded.username,
password=excluded.password, bearer_token=excluded.bearer_token, updated_at=excluded.updated_at`,
		credential.Ref, credential.AuthType, credential.Username, credential.Password, credential.BearerToken, now)
	if err != nil {
		return fmt.Errorf("upsert platform endpoint credential: %w", err)
	}
	return nil
}

func deletePlatformCredential(ctx context.Context, exec sqlExecutor, ref string) error {
	if strings.TrimSpace(ref) == "" {
		return nil
	}
	if _, err := exec.ExecContext(ctx, `DELETE FROM platform_endpoint_credentials WHERE ref = $1`, strings.TrimSpace(ref)); err != nil {
		return fmt.Errorf("delete platform endpoint credential: %w", err)
	}
	return nil
}

func validatePlatformCredential(credential PlatformCredential) error {
	if strings.TrimSpace(credential.Ref) == "" {
		return fmt.Errorf("platform endpoint credential ref is required")
	}
	switch credential.AuthType {
	case "basic":
		if strings.TrimSpace(credential.Username) == "" || credential.Password == "" || credential.BearerToken != "" {
			return fmt.Errorf("basic platform credential requires username and password only")
		}
	case "bearer":
		if credential.Username != "" || credential.Password != "" || credential.BearerToken == "" {
			return fmt.Errorf("bearer platform credential requires token only")
		}
	default:
		return fmt.Errorf("platform endpoint auth type must be basic or bearer")
	}
	return nil
}
