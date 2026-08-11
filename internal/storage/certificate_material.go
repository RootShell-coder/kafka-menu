package storage

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

type CertificateMaterial struct {
	ID             string
	Kind           string
	ReferenceCount int
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

func (s *Store) CreateCertificateMaterial(ctx context.Context, material CertificateMaterial) error {
	return createCertificateMaterial(ctx, s.db, material)
}

func createCertificateMaterial(ctx context.Context, exec sqlExecutor, material CertificateMaterial) error {
	if err := validateCertificateMaterial(material); err != nil {
		return err
	}
	now := dbTimeNow()
	_, err := exec.ExecContext(ctx, fmt.Sprintf(`
INSERT INTO certificate_materials (id, kind, created_at, updated_at)
VALUES (%s)
`, placeholders(4)), material.ID, material.Kind, now, now)
	if err != nil {
		return fmt.Errorf("create certificate material %s: %w", material.ID, err)
	}
	return nil
}

func (s *Store) GetCertificateMaterial(ctx context.Context, id string) (CertificateMaterial, error) {
	return getCertificateMaterial(ctx, s.db, id)
}

func getCertificateMaterial(ctx context.Context, query sqlQueryExecutor, id string) (CertificateMaterial, error) {
	if strings.TrimSpace(id) == "" {
		return CertificateMaterial{}, fmt.Errorf("certificate material id is required")
	}
	row := query.QueryRowContext(ctx, fmt.Sprintf(`
SELECT id, kind, created_at, updated_at,
       (SELECT COUNT(*) FROM kafka_secrets WHERE tls_ca_ref = certificate_materials.id)
       + (SELECT COUNT(*) FROM kafka_secrets WHERE tls_client_cert_ref = certificate_materials.id)
       + (SELECT COUNT(*) FROM kafka_secrets WHERE tls_client_key_ref = certificate_materials.id)
FROM certificate_materials
WHERE id = %s
`, placeholder(1)), id)
	return scanCertificateMaterial(row)
}

func (s *Store) ListCertificateMaterials(ctx context.Context) ([]CertificateMaterial, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT id, kind, created_at, updated_at,
       (SELECT COUNT(*) FROM kafka_secrets WHERE tls_ca_ref = certificate_materials.id)
       + (SELECT COUNT(*) FROM kafka_secrets WHERE tls_client_cert_ref = certificate_materials.id)
       + (SELECT COUNT(*) FROM kafka_secrets WHERE tls_client_key_ref = certificate_materials.id)
FROM certificate_materials
ORDER BY id
`)
	if err != nil {
		return nil, fmt.Errorf("list certificate materials: %w", err)
	}
	defer rows.Close()

	materials := make([]CertificateMaterial, 0)
	for rows.Next() {
		material, err := scanCertificateMaterial(rows)
		if err != nil {
			return nil, err
		}
		materials = append(materials, material)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate certificate materials: %w", err)
	}
	return materials, nil
}

func (s *Store) ListClustersUsingCertificate(ctx context.Context, id string) ([]Cluster, error) {
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`
SELECT `+clusterSelectColumnsC+`
FROM clusters c JOIN kafka_secrets s ON s.ref = c.secret_ref
WHERE s.tls_ca_ref = %s OR s.tls_client_cert_ref = %s OR s.tls_client_key_ref = %s
ORDER BY c.id
`, placeholder(1), placeholder(2), placeholder(3)), id, id, id)
	if err != nil {
		return nil, fmt.Errorf("list clusters using certificate: %w", err)
	}
	defer rows.Close()
	clusters := make([]Cluster, 0)
	for rows.Next() {
		cluster, err := scanCluster(rows)
		if err != nil {
			return nil, err
		}
		clusters = append(clusters, cluster)
	}
	return clusters, rows.Err()
}

func (s *Store) TouchCertificateMaterial(ctx context.Context, id string) error {
	return touchCertificateMaterial(ctx, s.db, id)
}

func touchCertificateMaterial(ctx context.Context, exec sqlExecutor, id string) error {
	if strings.TrimSpace(id) == "" {
		return fmt.Errorf("certificate material id is required")
	}
	result, err := exec.ExecContext(ctx, fmt.Sprintf(`
UPDATE certificate_materials SET updated_at = %s WHERE id = %s
`, placeholder(1), placeholder(2)), dbTimeNow(), id)
	if err != nil {
		return fmt.Errorf("touch certificate material %s: %w", id, err)
	}
	return requireAffected(result, "certificate material", id)
}

func (s *Store) CreateCertificateMaterialWithAudit(ctx context.Context, material CertificateMaterial, event AuditEvent) error {
	return s.withAudit(ctx, "create certificate material", event, func(tx *sql.Tx) error {
		return createCertificateMaterial(ctx, tx, material)
	})
}

func (s *Store) TouchCertificateMaterialWithAudit(ctx context.Context, id string, event AuditEvent) error {
	return s.withAudit(ctx, "replace certificate material", event, func(tx *sql.Tx) error {
		return touchCertificateMaterial(ctx, tx, id)
	})
}

func (s *Store) DeleteCertificateMaterialWithAudit(ctx context.Context, id string, event AuditEvent) error {
	return s.withAudit(ctx, "delete certificate material", event, func(tx *sql.Tx) error {
		count, err := certificateMaterialReferenceCount(ctx, tx, id)
		if err != nil {
			return err
		}
		if count > 0 {
			return ErrCertificateMaterialInUse
		}
		result, err := tx.ExecContext(ctx, fmt.Sprintf(`DELETE FROM certificate_materials WHERE id = %s`, placeholder(1)), id)
		if err != nil {
			return fmt.Errorf("delete certificate material %s: %w", id, err)
		}
		return requireAffected(result, "certificate material", id)
	})
}

func (s *Store) DeleteCertificateMaterial(ctx context.Context, id string) error {
	if strings.TrimSpace(id) == "" {
		return fmt.Errorf("certificate material id is required")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin delete certificate material %s: %w", id, err)
	}
	defer tx.Rollback()

	count, err := certificateMaterialReferenceCount(ctx, tx, id)
	if err != nil {
		return err
	}
	if count > 0 {
		return ErrCertificateMaterialInUse
	}
	result, err := tx.ExecContext(ctx, fmt.Sprintf(`DELETE FROM certificate_materials WHERE id = %s`, placeholder(1)), id)
	if err != nil {
		return fmt.Errorf("delete certificate material %s: %w", id, err)
	}
	if err := requireAffected(result, "certificate material", id); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit delete certificate material %s: %w", id, err)
	}
	return nil
}

func validateCertificateMaterial(material CertificateMaterial) error {
	if strings.TrimSpace(material.ID) == "" {
		return fmt.Errorf("certificate material id is required")
	}
	switch material.Kind {
	case "ca", "client-cert", "client-key":
		return nil
	default:
		return fmt.Errorf("certificate material kind is invalid")
	}
}

type certificateMaterialScanner interface {
	Scan(...any) error
}

func scanCertificateMaterial(scanner certificateMaterialScanner) (CertificateMaterial, error) {
	var material CertificateMaterial
	var createdAt, updatedAt any
	if err := scanner.Scan(&material.ID, &material.Kind, &createdAt, &updatedAt, &material.ReferenceCount); err != nil {
		if err == sql.ErrNoRows {
			return CertificateMaterial{}, ErrNotFound
		}
		return CertificateMaterial{}, err
	}
	material.CreatedAt = parseDBTime(createdAt)
	material.UpdatedAt = parseDBTime(updatedAt)
	return material, nil
}

func certificateMaterialReferenceCount(ctx context.Context, query sqlQueryExecutor, id string) (int, error) {
	var count int
	err := query.QueryRowContext(ctx, fmt.Sprintf(`
SELECT (SELECT COUNT(*) FROM kafka_secrets WHERE tls_ca_ref = %s)
       + (SELECT COUNT(*) FROM kafka_secrets WHERE tls_client_cert_ref = %s)
       + (SELECT COUNT(*) FROM kafka_secrets WHERE tls_client_key_ref = %s)
`, placeholder(1), placeholder(2), placeholder(3)), id, id, id).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count certificate material references %s: %w", id, err)
	}
	return count, nil
}

func requireAffected(result sql.Result, targetType, id string) error {
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read %s %s result: %w", targetType, id, err)
	}
	if affected == 0 {
		return ErrNotFound
	}
	return nil
}
