package storage

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

func (s *Store) withAudit(ctx context.Context, operation string, event AuditEvent, mutate func(*sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin %s: %w", operation, err)
	}
	defer tx.Rollback()
	if err := mutate(tx); err != nil {
		return err
	}
	if _, err := recordAuditEvent(ctx, tx, event); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit %s: %w", operation, err)
	}
	return nil
}

func (s *Store) UpsertClusterWithAudit(ctx context.Context, cluster Cluster, event AuditEvent) error {
	return s.withAudit(ctx, "audited cluster upsert", event, func(tx *sql.Tx) error {
		if err := upsertCluster(ctx, tx, cluster); err != nil {
			return err
		}
		if !cluster.Enabled {
			return revokeClusterAccess(ctx, tx, cluster.ID)
		}
		return nil
	})
}

func (s *Store) DeleteClusterWithAudit(ctx context.Context, id string, event AuditEvent) error {
	return s.withAudit(ctx, "audited cluster delete", event, func(tx *sql.Tx) error {
		cluster, err := getCluster(ctx, tx, id)
		if err != nil {
			return err
		}
		if err := cancelRecoverableClusterOperations(ctx, tx, id); err != nil {
			return err
		}
		if err := deleteCluster(ctx, tx, id); err != nil {
			return err
		}
		if IsLocalKafkaSecretRefForCluster(cluster.SecretRef, cluster.ID) {
			if err := deleteKafkaSecret(ctx, tx, cluster.SecretRef); err != nil && err != ErrNotFound {
				return err
			}
		}
		return nil
	})
}

func cancelRecoverableClusterOperations(ctx context.Context, tx *sql.Tx, clusterID string) error {
	now := dbTimeNow()
	_, err := tx.ExecContext(ctx, fmt.Sprintf(`UPDATE operations
SET status = 'cancelled', error_message = %s, updated_at = %s, completed_at = %s
WHERE cluster_id = %s AND status IN ('requested', 'running', 'submitted', 'outcome_unknown')`, placeholder(1), placeholder(2), placeholder(3), placeholder(4)),
		"cluster was deleted before operation reconciliation completed", now, now, clusterID)
	if err != nil {
		return fmt.Errorf("cancel recoverable operations for cluster %s: %w", clusterID, err)
	}
	return nil
}

func (s *Store) ImportClusterSettingsWithAudit(ctx context.Context, clusters []ClusterExport, event AuditEvent) error {
	return s.withAudit(ctx, "audited cluster import", event, func(tx *sql.Tx) error {
		if err := importClusterSettings(ctx, tx, clusters); err != nil {
			return err
		}
		for _, cluster := range clusters {
			if !cluster.Enabled {
				if err := revokeClusterAccess(ctx, tx, cluster.ID); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

func (s *Store) SaveClusterConfigurationWithAudit(ctx context.Context, cluster Cluster, materials ClusterTLSMaterials, credentials *KafkaSecret, event AuditEvent) error {
	return s.withAudit(ctx, "save cluster configuration", event, func(tx *sql.Tx) error {
		if err := upsertClusterConfiguration(ctx, tx, cluster, materials, credentials); err != nil {
			return err
		}
		if !cluster.Enabled {
			return revokeClusterAccess(ctx, tx, cluster.ID)
		}
		return nil
	})
}

func (s *Store) SavePlatformEndpointWithAudit(ctx context.Context, endpoint PlatformEndpoint, credential *PlatformCredential, clearCredential bool, event AuditEvent) error {
	return s.withAudit(ctx, "save platform endpoint", event, func(tx *sql.Tx) error {
		existing, err := scanPlatformEndpoint(tx.QueryRowContext(ctx, `SELECT `+platformEndpointColumns+` FROM platform_endpoints WHERE id = $1`, endpoint.ID))
		if err != nil && err != sql.ErrNoRows {
			return fmt.Errorf("load platform endpoint before save: %w", err)
		}
		if err == nil && endpoint.CredentialRef == "" {
			endpoint.CredentialRef = existing.CredentialRef
		}
		if clearCredential {
			if IsLocalPlatformCredentialRef(existing.CredentialRef) {
				if err := deletePlatformCredential(ctx, tx, existing.CredentialRef); err != nil {
					return err
				}
			}
			endpoint.CredentialRef = ""
		}
		if credential != nil {
			credential.Ref = LocalPlatformCredentialRef(endpoint.ID)
			if err := upsertPlatformCredential(ctx, tx, *credential); err != nil {
				return err
			}
			endpoint.CredentialRef = credential.Ref
		}
		return upsertPlatformEndpoint(ctx, tx, endpoint)
	})
}

func (s *Store) DeletePlatformEndpointWithAudit(ctx context.Context, id string, event AuditEvent) error {
	return s.withAudit(ctx, "delete platform endpoint", event, func(tx *sql.Tx) error {
		endpoint, err := scanPlatformEndpoint(tx.QueryRowContext(ctx, `SELECT `+platformEndpointColumns+` FROM platform_endpoints WHERE id = $1`, strings.TrimSpace(id)))
		if err == sql.ErrNoRows {
			return ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("load platform endpoint before delete: %w", err)
		}
		if err := deletePlatformEndpoint(ctx, tx, endpoint.ID); err != nil {
			return err
		}
		if IsLocalPlatformCredentialRef(endpoint.CredentialRef) {
			return deletePlatformCredential(ctx, tx, endpoint.CredentialRef)
		}
		return nil
	})
}

func revokeClusterAccess(ctx context.Context, tx *sql.Tx, clusterID string) error {
	if _, err := tx.ExecContext(ctx, fmt.Sprintf(`DELETE FROM session_cluster_selections WHERE cluster_id = %s`, placeholder(1)), clusterID); err != nil {
		return fmt.Errorf("clear cluster session selections: %w", err)
	}
	if _, err := tx.ExecContext(ctx, fmt.Sprintf(`DELETE FROM cluster_user_assignments WHERE cluster_id = %s`, placeholder(1)), clusterID); err != nil {
		return fmt.Errorf("clear cluster user assignments: %w", err)
	}
	return nil
}

func upsertClusterConfiguration(ctx context.Context, tx *sql.Tx, cluster Cluster, materials ClusterTLSMaterials, credentials *KafkaSecret) error {
	if (materials.ClientCertRef == "") != (materials.ClientKeyRef == "") {
		return fmt.Errorf("client certificate and private key references must be configured together")
	}
	for _, reference := range []struct{ id, kind string }{
		{materials.CARef, "ca"},
		{materials.ClientCertRef, "client-cert"},
		{materials.ClientKeyRef, "client-key"},
	} {
		if reference.id == "" {
			continue
		}
		material, err := getCertificateMaterial(ctx, tx, reference.id)
		if err != nil {
			return err
		}
		if material.Kind != reference.kind {
			return fmt.Errorf("certificate material %s has kind %s, want %s", reference.id, material.Kind, reference.kind)
		}
	}

	secretRef := cluster.SecretRef
	if secretRef == "" {
		secretRef = LocalKafkaSecretRef(cluster.ID)
		cluster.SecretRef = secretRef
	}
	secret := KafkaSecret{Ref: secretRef}
	if existing, err := getKafkaSecret(ctx, tx, secretRef); err == nil {
		secret = existing
	} else if err != ErrNotFound {
		return err
	}
	secret.TLSCARef = materials.CARef
	secret.TLSClientCertRef = materials.ClientCertRef
	secret.TLSClientKeyRef = materials.ClientKeyRef
	if cluster.SASLMechanism == "" {
		clearKafkaAuthentication(&secret)
	} else if credentials != nil {
		copyKafkaAuthentication(&secret, *credentials)
	}
	if err := upsertKafkaSecret(ctx, tx, secret); err != nil {
		return err
	}
	return upsertCluster(ctx, tx, cluster)
}

func clearKafkaAuthentication(secret *KafkaSecret) {
	copyKafkaAuthentication(secret, KafkaSecret{})
}

func copyKafkaAuthentication(target *KafkaSecret, source KafkaSecret) {
	target.Username = source.Username
	target.Password = source.Password
	target.AuthIdentity = source.AuthIdentity
	target.SCRAMAuthzID = source.SCRAMAuthzID
	target.OAuthTokenURL = source.OAuthTokenURL
	target.OAuthClientID = source.OAuthClientID
	target.OAuthClientSecret = source.OAuthClientSecret
	target.OAuthScopesJSON = source.OAuthScopesJSON
	target.OAuthExtensionsJSON = source.OAuthExtensionsJSON
	target.KerberosService = source.KerberosService
	target.KerberosRealm = source.KerberosRealm
	target.KerberosConfigRef = source.KerberosConfigRef
	target.KerberosAuthType = source.KerberosAuthType
	target.KerberosKeytabRef = source.KerberosKeytabRef
	target.KerberosCCacheRef = source.KerberosCCacheRef
}

func (s *Store) UpsertAccessGroupWithAudit(ctx context.Context, group AccessGroup, event AuditEvent) error {
	return s.withAudit(ctx, "audited access group upsert", event, func(tx *sql.Tx) error {
		return upsertAccessGroup(ctx, tx, group)
	})
}

func (s *Store) DeleteAccessGroupWithAudit(ctx context.Context, id string, event AuditEvent) error {
	return s.withAudit(ctx, "audited access group delete", event, func(tx *sql.Tx) error {
		return deleteAccessGroup(ctx, tx, id)
	})
}

func (s *Store) ReplaceUserGroupAssignmentsWithAudit(ctx context.Context, source, principalID string, groupIDs []string, event AuditEvent) error {
	return s.withAudit(ctx, "audited user group assignments replace", event, func(tx *sql.Tx) error {
		return replaceUserGroupAssignments(ctx, tx, source, principalID, groupIDs)
	})
}

func (s *Store) UpsertAccessRoleWithAudit(ctx context.Context, role AccessRole, event AuditEvent) error {
	return s.withAudit(ctx, "audited access role upsert", event, func(tx *sql.Tx) error {
		return upsertAccessRole(ctx, tx, role)
	})
}

func (s *Store) DeleteAccessRoleWithAudit(ctx context.Context, id string, event AuditEvent) error {
	return s.withAudit(ctx, "audited access role delete", event, func(tx *sql.Tx) error {
		return deleteAccessRole(ctx, tx, id)
	})
}

func (s *Store) ArchiveAccessRoleWithAudit(ctx context.Context, id string, event AuditEvent) error {
	return s.withAudit(ctx, "audited access role archive", event, func(tx *sql.Tx) error {
		return archiveAccessRole(ctx, tx, id)
	})
}

func (s *Store) RestoreAccessRoleVersionWithAudit(ctx context.Context, id string, version int, event AuditEvent) error {
	return s.withAudit(ctx, "audited access role version restore", event, func(tx *sql.Tx) error {
		return restoreAccessRoleVersion(ctx, tx, id, version)
	})
}

func (s *Store) RestoreAccessGroupVersionWithAudit(ctx context.Context, id string, version int, event AuditEvent) error {
	return s.withAudit(ctx, "audited access Role Set version restore", event, func(tx *sql.Tx) error {
		return restoreAccessGroupVersion(ctx, tx, id, version)
	})
}
