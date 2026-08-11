package storage

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

type KerberosMaterial struct {
	ID             string
	Kind           string
	ReferenceCount int
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

func (s *Store) CreateKerberosMaterialWithAudit(ctx context.Context, material KerberosMaterial, event AuditEvent) error {
	return s.withAudit(ctx, "create kerberos material", event, func(tx *sql.Tx) error {
		if err := validateKerberosMaterial(material); err != nil {
			return err
		}
		now := dbTimeNow()
		_, err := tx.ExecContext(ctx, fmt.Sprintf(`INSERT INTO kerberos_materials (id, kind, created_at, updated_at) VALUES (%s)`, placeholders(4)), material.ID, material.Kind, now, now)
		return err
	})
}

func (s *Store) GetKerberosMaterial(ctx context.Context, id string) (KerberosMaterial, error) {
	row := s.db.QueryRowContext(ctx, fmt.Sprintf(`
SELECT id, kind, created_at, updated_at,
       (SELECT COUNT(*) FROM kafka_secrets WHERE kerberos_config_ref = kerberos_materials.id)
       + (SELECT COUNT(*) FROM kafka_secrets WHERE kerberos_keytab_ref = kerberos_materials.id)
       + (SELECT COUNT(*) FROM kafka_secrets WHERE kerberos_ccache_ref = kerberos_materials.id)
FROM kerberos_materials WHERE id = %s`, placeholder(1)), id)
	return scanKerberosMaterial(row)
}

func (s *Store) ListKerberosMaterials(ctx context.Context) ([]KerberosMaterial, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT id, kind, created_at, updated_at,
       (SELECT COUNT(*) FROM kafka_secrets WHERE kerberos_config_ref = kerberos_materials.id)
       + (SELECT COUNT(*) FROM kafka_secrets WHERE kerberos_keytab_ref = kerberos_materials.id)
       + (SELECT COUNT(*) FROM kafka_secrets WHERE kerberos_ccache_ref = kerberos_materials.id)
FROM kerberos_materials ORDER BY id`)
	if err != nil {
		return nil, fmt.Errorf("list kerberos materials: %w", err)
	}
	defer rows.Close()
	result := make([]KerberosMaterial, 0)
	for rows.Next() {
		item, err := scanKerberosMaterial(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, item)
	}
	return result, rows.Err()
}

func (s *Store) ListClustersUsingKerberosMaterial(ctx context.Context, id string) ([]Cluster, error) {
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`
SELECT `+clusterSelectColumnsC+`
FROM clusters c JOIN kafka_secrets s ON s.ref = c.secret_ref
WHERE s.kerberos_config_ref = %s OR s.kerberos_keytab_ref = %s OR s.kerberos_ccache_ref = %s
ORDER BY c.id`, placeholder(1), placeholder(2), placeholder(3)), id, id, id)
	if err != nil {
		return nil, fmt.Errorf("list clusters using kerberos material: %w", err)
	}
	defer rows.Close()
	result := make([]Cluster, 0)
	for rows.Next() {
		cluster, err := scanCluster(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, cluster)
	}
	return result, rows.Err()
}

func (s *Store) TouchKerberosMaterialWithAudit(ctx context.Context, id string, event AuditEvent) error {
	return s.withAudit(ctx, "replace kerberos material", event, func(tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, fmt.Sprintf(`UPDATE kerberos_materials SET updated_at = %s WHERE id = %s`, placeholder(1), placeholder(2)), dbTimeNow(), id)
		if err != nil {
			return err
		}
		return requireAffected(result, "kerberos material", id)
	})
}

func (s *Store) DeleteKerberosMaterialWithAudit(ctx context.Context, id string, event AuditEvent) error {
	return s.withAudit(ctx, "delete kerberos material", event, func(tx *sql.Tx) error {
		count, err := kerberosMaterialReferenceCount(ctx, tx, id)
		if err != nil {
			return err
		}
		if count > 0 {
			return ErrKerberosMaterialInUse
		}
		result, err := tx.ExecContext(ctx, fmt.Sprintf(`DELETE FROM kerberos_materials WHERE id = %s`, placeholder(1)), id)
		if err != nil {
			return err
		}
		return requireAffected(result, "kerberos material", id)
	})
}

func validateKerberosMaterial(material KerberosMaterial) error {
	if strings.TrimSpace(material.ID) == "" {
		return fmt.Errorf("kerberos material id is required")
	}
	switch material.Kind {
	case "config", "keytab", "ccache":
		return nil
	default:
		return fmt.Errorf("kerberos material kind is invalid")
	}
}

type kerberosMaterialScanner interface{ Scan(...any) error }

func scanKerberosMaterial(scanner kerberosMaterialScanner) (KerberosMaterial, error) {
	var material KerberosMaterial
	var createdAt, updatedAt any
	if err := scanner.Scan(&material.ID, &material.Kind, &createdAt, &updatedAt, &material.ReferenceCount); err != nil {
		if err == sql.ErrNoRows {
			return KerberosMaterial{}, ErrNotFound
		}
		return KerberosMaterial{}, err
	}
	material.CreatedAt, material.UpdatedAt = parseDBTime(createdAt), parseDBTime(updatedAt)
	return material, nil
}

func kerberosMaterialReferenceCount(ctx context.Context, query sqlQueryExecutor, id string) (int, error) {
	var count int
	err := query.QueryRowContext(ctx, fmt.Sprintf(`
SELECT (SELECT COUNT(*) FROM kafka_secrets WHERE kerberos_config_ref = %s)
       + (SELECT COUNT(*) FROM kafka_secrets WHERE kerberos_keytab_ref = %s)
       + (SELECT COUNT(*) FROM kafka_secrets WHERE kerberos_ccache_ref = %s)`, placeholder(1), placeholder(2), placeholder(3)), id, id, id).Scan(&count)
	return count, err
}
