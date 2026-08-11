package storage

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

type KafkaSecret struct {
	Ref                 string
	Username            string
	Password            string
	AuthIdentity        string
	SCRAMAuthzID        string
	OAuthTokenURL       string
	OAuthClientID       string
	OAuthClientSecret   string
	OAuthScopesJSON     string
	OAuthExtensionsJSON string
	TLSCARef            string
	TLSClientCertRef    string
	TLSClientKeyRef     string
	KerberosService     string
	KerberosRealm       string
	KerberosConfigRef   string
	KerberosAuthType    string
	KerberosKeytabRef   string
	KerberosCCacheRef   string
	CreatedAt           time.Time
	UpdatedAt           time.Time
}

type ClusterTLSMaterials struct {
	CARef         string
	ClientCertRef string
	ClientKeyRef  string
}

func (s *Store) GetClusterTLSMaterials(ctx context.Context, clusterID string) (ClusterTLSMaterials, error) {
	cluster, err := s.GetCluster(ctx, clusterID)
	if err != nil {
		return ClusterTLSMaterials{}, err
	}
	if cluster.SecretRef == "" {
		return ClusterTLSMaterials{}, nil
	}
	secret, err := s.GetKafkaSecret(ctx, cluster.SecretRef)
	if err != nil {
		if err == ErrNotFound {
			return ClusterTLSMaterials{}, nil
		}
		return ClusterTLSMaterials{}, err
	}
	return ClusterTLSMaterials{CARef: secret.TLSCARef, ClientCertRef: secret.TLSClientCertRef, ClientKeyRef: secret.TLSClientKeyRef}, nil
}

func LocalKafkaSecretRef(clusterID string) string {
	return "postgres:kafka/" + strings.TrimSpace(clusterID)
}

func IsLocalKafkaSecretRefForCluster(ref, clusterID string) bool {
	ref = strings.TrimSpace(ref)
	clusterID = strings.TrimSpace(clusterID)
	if ref == "" || clusterID == "" {
		return false
	}
	return ref == LocalKafkaSecretRef(clusterID)
}

func (s *Store) UpsertKafkaSecret(ctx context.Context, secret KafkaSecret) error {
	return upsertKafkaSecret(ctx, s.db, secret)
}

func upsertKafkaSecret(ctx context.Context, exec sqlExecutor, secret KafkaSecret) error {
	if secret.Ref == "" {
		return fmt.Errorf("kafka secret ref is required")
	}

	now := dbTimeNow()
	_, err := exec.ExecContext(ctx, fmt.Sprintf(`
INSERT INTO kafka_secrets (
    ref, username, password, auth_identity, scram_authz_id,
    oauth_token_url, oauth_client_id, oauth_client_secret, oauth_scopes_json,
    oauth_extensions_json, tls_ca_ref, tls_client_cert_ref, tls_client_key_ref,
    kerberos_service, kerberos_realm, kerberos_config_ref,
    kerberos_auth_type, kerberos_keytab_ref, kerberos_ccache_ref, created_at, updated_at
) VALUES (%s)
ON CONFLICT(ref) DO UPDATE SET
    username = excluded.username,
    password = excluded.password,
    auth_identity = excluded.auth_identity,
    scram_authz_id = excluded.scram_authz_id,
    oauth_token_url = excluded.oauth_token_url,
    oauth_client_id = excluded.oauth_client_id,
    oauth_client_secret = excluded.oauth_client_secret,
    oauth_scopes_json = excluded.oauth_scopes_json,
    oauth_extensions_json = excluded.oauth_extensions_json,
    tls_ca_ref = excluded.tls_ca_ref,
    tls_client_cert_ref = excluded.tls_client_cert_ref,
    tls_client_key_ref = excluded.tls_client_key_ref,
    kerberos_service = excluded.kerberos_service,
    kerberos_realm = excluded.kerberos_realm,
    kerberos_config_ref = excluded.kerberos_config_ref,
    kerberos_auth_type = excluded.kerberos_auth_type,
    kerberos_keytab_ref = excluded.kerberos_keytab_ref,
    kerberos_ccache_ref = excluded.kerberos_ccache_ref,
    updated_at = excluded.updated_at
`, placeholders(21)),
		secret.Ref,
		secret.Username,
		secret.Password,
		secret.AuthIdentity,
		secret.SCRAMAuthzID,
		secret.OAuthTokenURL,
		secret.OAuthClientID,
		secret.OAuthClientSecret,
		secret.OAuthScopesJSON,
		secret.OAuthExtensionsJSON,
		secret.TLSCARef,
		secret.TLSClientCertRef,
		secret.TLSClientKeyRef,
		secret.KerberosService,
		secret.KerberosRealm,
		secret.KerberosConfigRef,
		secret.KerberosAuthType,
		secret.KerberosKeytabRef,
		secret.KerberosCCacheRef,
		now,
		now,
	)
	if err != nil {
		return fmt.Errorf("upsert kafka secret %s: %w", secret.Ref, err)
	}
	return nil
}

func (s *Store) GetKafkaSecret(ctx context.Context, ref string) (KafkaSecret, error) {
	return getKafkaSecret(ctx, s.db, ref)
}

func getKafkaSecret(ctx context.Context, query sqlQueryExecutor, ref string) (KafkaSecret, error) {
	row := query.QueryRowContext(ctx, fmt.Sprintf(`
SELECT ref, username, password, auth_identity, scram_authz_id,
       oauth_token_url, oauth_client_id, oauth_client_secret, oauth_scopes_json,
       oauth_extensions_json, tls_ca_ref, tls_client_cert_ref, tls_client_key_ref,
       kerberos_service, kerberos_realm, kerberos_config_ref,
       kerberos_auth_type, kerberos_keytab_ref, kerberos_ccache_ref, created_at, updated_at
FROM kafka_secrets
WHERE ref = %s
`, placeholder(1)), ref)

	var secret KafkaSecret
	var createdAt, updatedAt any
	if err := row.Scan(
		&secret.Ref,
		&secret.Username,
		&secret.Password,
		&secret.AuthIdentity,
		&secret.SCRAMAuthzID,
		&secret.OAuthTokenURL,
		&secret.OAuthClientID,
		&secret.OAuthClientSecret,
		&secret.OAuthScopesJSON,
		&secret.OAuthExtensionsJSON,
		&secret.TLSCARef,
		&secret.TLSClientCertRef,
		&secret.TLSClientKeyRef,
		&secret.KerberosService,
		&secret.KerberosRealm,
		&secret.KerberosConfigRef,
		&secret.KerberosAuthType,
		&secret.KerberosKeytabRef,
		&secret.KerberosCCacheRef,
		&createdAt,
		&updatedAt,
	); err != nil {
		if err == sql.ErrNoRows {
			return KafkaSecret{}, ErrNotFound
		}
		return KafkaSecret{}, err
	}
	secret.CreatedAt = parseDBTime(createdAt)
	secret.UpdatedAt = parseDBTime(updatedAt)
	return secret, nil
}

func (s *Store) DeleteKafkaSecret(ctx context.Context, ref string) error {
	return deleteKafkaSecret(ctx, s.db, ref)
}

func deleteKafkaSecret(ctx context.Context, exec sqlExecutor, ref string) error {
	if ref == "" {
		return fmt.Errorf("kafka secret ref is required")
	}
	result, err := exec.ExecContext(ctx, fmt.Sprintf(`DELETE FROM kafka_secrets WHERE ref = %s`, placeholder(1)), ref)
	if err != nil {
		return fmt.Errorf("delete kafka secret %s: %w", ref, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("delete kafka secret %s: %w", ref, err)
	}
	if affected == 0 {
		return ErrNotFound
	}
	return nil
}
