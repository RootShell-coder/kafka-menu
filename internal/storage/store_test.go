package storage

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestOpenMigratesSchema(t *testing.T) {
	store := openTestStore(t)
	defer store.Close()

	var count int
	if err := store.DB().QueryRow(`SELECT COUNT(*) FROM schema_migrations WHERE version = $1`, "001_init.sql").Scan(&count); err != nil {
		t.Fatalf("query schema_migrations: %v", err)
	}
	if count != 1 {
		t.Fatalf("expected migration to be recorded once, got %d", count)
	}
}

func TestPostgresMigrationNamesUsePostgresDirectory(t *testing.T) {
	names, err := migrationNames()
	if err != nil {
		t.Fatalf("postgres migration names: %v", err)
	}
	if len(names) == 0 {
		t.Fatal("expected postgres migration names")
	}
	if names[0] != "001_init.sql" {
		t.Fatalf("first postgres migration = %q, want 001_init.sql", names[0])
	}
}

func TestPlatformEndpointMigrationNormalizesLegacyURLs(t *testing.T) {
	body, err := migrationFiles.ReadFile("migrations/postgres/047_platform_endpoints.sql")
	if err != nil {
		t.Fatal(err)
	}
	schema := string(body)
	for _, required := range []string{"platform_endpoints", "session_platform_endpoint_selections", "schema_registry", "ksqldb", "kafka_connect", "credential_ref", "request_timeout_ms", "row_limit", "byte_limit"} {
		if !strings.Contains(schema, required) {
			t.Fatalf("platform endpoint migration is missing %q", required)
		}
	}
}

func TestLegacyPlatformURLColumnsAreRemovedAfterNormalization(t *testing.T) {
	body, err := migrationFiles.ReadFile("migrations/postgres/049_remove_legacy_platform_urls.sql")
	if err != nil {
		t.Fatal(err)
	}
	schema := string(body)
	for _, column := range []string{"schema_registry_url", "ksqldb_url", "kafka_connect_url"} {
		if !strings.Contains(schema, "DROP COLUMN IF EXISTS "+column) {
			t.Fatalf("legacy platform URL migration does not remove %q", column)
		}
	}
}

func TestPlatformEndpointsHaveIndependentSessionSelection(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	defer store.Close()
	cluster := Cluster{ID: "platform-cluster", Name: "Platform", BootstrapServers: "kafka:9092", KafkaVersion: "4.0.0", Enabled: true}
	if err := store.UpsertCluster(ctx, cluster); err != nil {
		t.Fatal(err)
	}
	first := PlatformEndpoint{ID: "ksql-a", ClusterID: cluster.ID, Kind: PlatformKSQLDB, Name: "Primary", URL: "http://ksql-a:8088", Enabled: true, Default: true, RequestTimeout: 5 * time.Second, RowLimit: 500, ByteLimit: 4 << 20}
	second := PlatformEndpoint{ID: "ksql-b", ClusterID: cluster.ID, Kind: PlatformKSQLDB, Name: "Analytics", URL: "http://ksql-b:8088", Enabled: true, RequestTimeout: 10 * time.Second, RowLimit: 100, ByteLimit: 1 << 20}
	if err := store.UpsertPlatformEndpoint(ctx, first); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertPlatformEndpoint(ctx, second); err != nil {
		t.Fatal(err)
	}
	selected, err := store.GetSessionPlatformEndpoint(ctx, "session-a", cluster.ID, PlatformKSQLDB)
	if err != nil || selected.ID != first.ID {
		t.Fatalf("default endpoint=%#v err=%v", selected, err)
	}
	event := AuditEvent{PrincipalSource: "local-root", PrincipalID: "root", Operation: "platform.endpoint.select", Success: true}
	if err := store.SelectSessionPlatformEndpointWithAudit(ctx, "session-a", cluster.ID, PlatformKSQLDB, second.ID, event); err != nil {
		t.Fatal(err)
	}
	if err := store.UpdatePlatformEndpointHealth(ctx, second.ID, false, "bounded probe failed"); err != nil {
		t.Fatal(err)
	}
	secondHealth, err := store.GetPlatformEndpoint(ctx, second.ID)
	if err != nil || secondHealth.HealthStatus != "offline" || secondHealth.LastError != "bounded probe failed" || secondHealth.HealthCheckedAt.IsZero() {
		t.Fatalf("endpoint health=%#v err=%v", secondHealth, err)
	}
	selectedA, _ := store.GetSessionPlatformEndpoint(ctx, "session-a", cluster.ID, PlatformKSQLDB)
	selectedB, _ := store.GetSessionPlatformEndpoint(ctx, "session-b", cluster.ID, PlatformKSQLDB)
	if selectedA.ID != second.ID || selectedB.ID != first.ID {
		t.Fatalf("session endpoints: a=%s b=%s", selectedA.ID, selectedB.ID)
	}
	second.Enabled = false
	if err := store.UpsertPlatformEndpoint(ctx, second); err != nil {
		t.Fatal(err)
	}
	fallback, err := store.GetSessionPlatformEndpoint(ctx, "session-a", cluster.ID, PlatformKSQLDB)
	if err != nil || fallback.ID != first.ID {
		t.Fatalf("disabled selected endpoint did not fail over to default: endpoint=%#v err=%v", fallback, err)
	}
}

func TestKafkaSecretTLSMigrationUsesLogicalReferencesOnly(t *testing.T) {
	body, err := migrationFiles.ReadFile("migrations/postgres/010_kafka_secret_tls_material_refs.sql")
	if err != nil {
		t.Fatalf("read TLS reference migration: %v", err)
	}
	schema := string(body)
	for _, column := range []string{"tls_ca_ref", "tls_client_cert_ref", "tls_client_key_ref"} {
		if !strings.Contains(schema, "ADD COLUMN IF NOT EXISTS "+column) {
			t.Fatalf("TLS reference migration is missing %q", column)
		}
	}
	for _, legacy := range []string{"tls_ca_pem", "tls_client_cert_pem", "tls_client_key_pem"} {
		if !strings.Contains(schema, "DROP COLUMN IF EXISTS "+legacy) {
			t.Fatalf("TLS reference migration does not remove %q", legacy)
		}
	}
}

func TestKafkaVersionMigrationRejectsNewEmptyValuesWithoutBreakingLegacyRows(t *testing.T) {
	body, err := migrationFiles.ReadFile("migrations/postgres/023_require_cluster_kafka_version.sql")
	if err != nil {
		t.Fatalf("read Kafka version migration: %v", err)
	}
	schema := string(body)
	for _, required := range []string{"clusters_kafka_version_required", "btrim(kafka_version) <> ''", "NOT VALID"} {
		if !strings.Contains(schema, required) {
			t.Fatalf("Kafka version migration is missing %q", required)
		}
	}
}

func TestPostgresAuditSchemaHasOnlyStructuredIdentity(t *testing.T) {
	body, err := migrationFiles.ReadFile("migrations/postgres/001_init.sql")
	if err != nil {
		t.Fatalf("read PostgreSQL baseline migration: %v", err)
	}
	schema := string(body)
	for _, column := range []string{
		"principal_source", "principal_id", "principal_username", "principal_email",
		"session_id", "request_id", "remote_address", "effective_group_id",
		"capability", "decision_code", "decision_reason",
	} {
		if !strings.Contains(schema, column) {
			t.Fatalf("audit schema is missing %q", column)
		}
	}
	for _, legacy := range []string{"os_username", "machine_name"} {
		if strings.Contains(schema, legacy) {
			t.Fatalf("audit schema still contains legacy column %q", legacy)
		}
	}
}

func TestClusterRepository(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	defer store.Close()

	cluster := Cluster{
		ID:               "local",
		Name:             "Local",
		BootstrapServers: "localhost:9092",
		KafkaVersion:     "4.0.0",
		TLSEnabled:       true,
		TLSServerName:    "kafka.example.com",
		TLSMinVersion:    "1.3",
		ClientID:         "kafkamenu-test",
		RackID:           "rack-a",
		MetadataRefresh:  time.Minute,
		MetadataRetryMax: 5,
		MetadataBackoff:  300 * time.Millisecond,
		DialTimeout:      2 * time.Second,
		ReadTimeout:      3 * time.Second,
		WriteTimeout:     4 * time.Second,
		SASLMechanism:    "SCRAM-SHA-512",
		SecretRef:        "os-keyring:kafka/local",
		Description:      "Local test cluster",
		ReadOnly:         true,
		Enabled:          true,
	}

	if err := store.UpsertCluster(ctx, cluster); err != nil {
		t.Fatalf("upsert cluster: %v", err)
	}

	got, err := store.GetCluster(ctx, "local")
	if err != nil {
		t.Fatalf("get cluster: %v", err)
	}
	if got.Name != cluster.Name || got.BootstrapServers != cluster.BootstrapServers {
		t.Fatalf("unexpected cluster: %#v", got)
	}
	if !got.TLSEnabled || !got.ReadOnly || !got.Enabled {
		t.Fatalf("unexpected cluster booleans: %#v", got)
	}
	if got.TLSServerName != cluster.TLSServerName || got.TLSMinVersion != cluster.TLSMinVersion {
		t.Fatalf("unexpected TLS policy: %#v", got)
	}
	if got.ClientID != cluster.ClientID || got.RackID != cluster.RackID || got.MetadataRefresh != cluster.MetadataRefresh || got.MetadataRetryMax != cluster.MetadataRetryMax || got.MetadataBackoff != cluster.MetadataBackoff || got.DialTimeout != cluster.DialTimeout || got.ReadTimeout != cluster.ReadTimeout || got.WriteTimeout != cluster.WriteTimeout {
		t.Fatalf("unexpected connection policy: %#v", got)
	}
	if got.SecretRef != cluster.SecretRef {
		t.Fatalf("unexpected secret ref: %q", got.SecretRef)
	}

	clusters, err := store.ListClusters(ctx)
	if err != nil {
		t.Fatalf("list clusters: %v", err)
	}
	if len(clusters) != 1 {
		t.Fatalf("expected 1 cluster, got %d", len(clusters))
	}

	if err := store.DeleteCluster(ctx, "local"); err != nil {
		t.Fatalf("delete cluster: %v", err)
	}
	if _, err := store.GetCluster(ctx, "local"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected deleted cluster to be missing, got %v", err)
	}
}

func TestKafkaSecretRepository(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	defer store.Close()

	secret := KafkaSecret{
		Ref:                 "postgres:kafka/local",
		Username:            "user",
		Password:            "pass",
		AuthIdentity:        "admin",
		OAuthTokenURL:       "https://identity.example/token",
		OAuthClientID:       "client",
		OAuthClientSecret:   "secret",
		OAuthScopesJSON:     `["kafka.read"]`,
		OAuthExtensionsJSON: `{"logical_cluster":"lkc"}`,
		TLSCARef:            "team-a-ca",
		TLSClientCertRef:    "team-a-client",
		TLSClientKeyRef:     "team-a-client",
		KerberosRealm:       "EXAMPLE.COM",
		KerberosConfigRef:   "team-krb5",
		KerberosAuthType:    "user-password",
	}
	if err := store.UpsertKafkaSecret(ctx, secret); err != nil {
		t.Fatalf("upsert kafka secret: %v", err)
	}

	got, err := store.GetKafkaSecret(ctx, secret.Ref)
	if err != nil {
		t.Fatalf("get kafka secret: %v", err)
	}
	if got.Username != secret.Username || got.Password != secret.Password || got.OAuthTokenURL != secret.OAuthTokenURL || got.OAuthClientID != secret.OAuthClientID || got.OAuthClientSecret != secret.OAuthClientSecret || got.OAuthScopesJSON != secret.OAuthScopesJSON {
		t.Fatalf("unexpected kafka secret: %#v", got)
	}
	if got.TLSCARef != "team-a-ca" ||
		got.TLSClientCertRef != "team-a-client" ||
		got.TLSClientKeyRef != "team-a-client" {
		t.Fatalf("unexpected TLS secret fields: %#v", got)
	}

	if err := store.DeleteKafkaSecret(ctx, secret.Ref); err != nil {
		t.Fatalf("delete kafka secret: %v", err)
	}
	if _, err := store.GetKafkaSecret(ctx, secret.Ref); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected deleted secret to be missing, got %v", err)
	}
}

func TestCertificateMaterialRepositoryRejectsInUseMaterial(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	defer store.Close()

	material := CertificateMaterial{ID: "team-a-ca", Kind: "ca"}
	if err := store.CreateCertificateMaterial(ctx, material); err != nil {
		t.Fatalf("create certificate material: %v", err)
	}
	if err := store.UpsertKafkaSecret(ctx, KafkaSecret{Ref: "postgres:kafka/local", TLSCARef: material.ID}); err != nil {
		t.Fatalf("create referenced secret: %v", err)
	}
	got, err := store.GetCertificateMaterial(ctx, material.ID)
	if err != nil {
		t.Fatalf("get certificate material: %v", err)
	}
	if got.ReferenceCount != 1 || got.Kind != material.Kind || got.CreatedAt.IsZero() || got.UpdatedAt.IsZero() {
		t.Fatalf("unexpected certificate material: %#v", got)
	}
	if err := store.DeleteCertificateMaterial(ctx, material.ID); !errors.Is(err, ErrCertificateMaterialInUse) {
		t.Fatalf("delete referenced certificate material error = %v, want in-use error", err)
	}
	if err := store.DeleteKafkaSecret(ctx, "postgres:kafka/local"); err != nil {
		t.Fatalf("delete referenced secret: %v", err)
	}
	if err := store.TouchCertificateMaterial(ctx, material.ID); err != nil {
		t.Fatalf("touch certificate material: %v", err)
	}
	if err := store.DeleteCertificateMaterial(ctx, material.ID); err != nil {
		t.Fatalf("delete unused certificate material: %v", err)
	}
	if _, err := store.GetCertificateMaterial(ctx, material.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("get deleted certificate material error = %v, want not found", err)
	}
}

func TestKerberosMaterialRepositoryRejectsInUseMaterial(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	defer store.Close()
	event := AuditEvent{Operation: "kerberos.test", TargetType: "kerberos_material", TargetName: "team-config", Success: true}
	material := KerberosMaterial{ID: "team-config", Kind: "config"}
	if err := store.CreateKerberosMaterialWithAudit(ctx, material, event); err != nil {
		t.Fatalf("create kerberos material: %v", err)
	}
	secretRef := LocalKafkaSecretRef("gssapi")
	if err := store.UpsertKafkaSecret(ctx, KafkaSecret{Ref: secretRef, KerberosConfigRef: material.ID}); err != nil {
		t.Fatalf("create referenced secret: %v", err)
	}
	if err := store.UpsertCluster(ctx, Cluster{ID: "gssapi", Name: "GSSAPI", BootstrapServers: "kafka:9092", KafkaVersion: "4.0.0", SecretRef: secretRef, SASLMechanism: "GSSAPI", Enabled: true}); err != nil {
		t.Fatalf("create cluster: %v", err)
	}
	got, err := store.GetKerberosMaterial(ctx, material.ID)
	if err != nil || got.ReferenceCount != 1 || got.Kind != material.Kind {
		t.Fatalf("material=%#v err=%v", got, err)
	}
	clusters, err := store.ListClustersUsingKerberosMaterial(ctx, material.ID)
	if err != nil || len(clusters) != 1 || clusters[0].ID != "gssapi" {
		t.Fatalf("clusters=%#v err=%v", clusters, err)
	}
	if err := store.DeleteKerberosMaterialWithAudit(ctx, material.ID, event); !errors.Is(err, ErrKerberosMaterialInUse) {
		t.Fatalf("delete referenced material error=%v", err)
	}
	if err := store.DeleteKafkaSecret(ctx, secretRef); err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteKerberosMaterialWithAudit(ctx, material.ID, event); err != nil {
		t.Fatalf("delete unused material: %v", err)
	}
}

func TestClusterUserAssignmentRepository(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	defer store.Close()
	if err := store.UpsertCluster(ctx, Cluster{ID: "team-a", Name: "Team A", BootstrapServers: "kafka:9092", KafkaVersion: "4.0.0", Enabled: true}); err != nil {
		t.Fatalf("create cluster: %v", err)
	}
	if err := store.UpsertCluster(ctx, Cluster{ID: "fallback", Name: "Fallback", BootstrapServers: "kafka:9092", KafkaVersion: "4.0.0", Enabled: true}); err != nil {
		t.Fatalf("create fallback cluster: %v", err)
	}
	assignment := ClusterUserAssignment{PrincipalSource: "oidc:https://issuer.example", PrincipalID: "user-1", ClusterID: "team-a"}
	if err := store.AssignClusterUser(ctx, assignment); err != nil {
		t.Fatalf("assign user: %v", err)
	}
	assignments, err := store.ListClusterUserAssignments(ctx, assignment.ClusterID)
	if err != nil {
		t.Fatalf("list assignments: %v", err)
	}
	if len(assignments) != 1 || assignments[0].PrincipalID != assignment.PrincipalID || assignments[0].CreatedAt.IsZero() {
		t.Fatalf("unexpected assignments: %#v", assignments)
	}
	selectionEvent := AuditEvent{Operation: "cluster.select", TargetType: "cluster", TargetName: assignment.ClusterID, Success: true, PrincipalSource: assignment.PrincipalSource, PrincipalID: assignment.PrincipalID}
	if err := store.SelectSessionClusterWithAudit(ctx, "session-user-1", assignment.ClusterID, selectionEvent); err != nil {
		t.Fatalf("select assigned cluster: %v", err)
	}
	deleteEvent := AuditEvent{Operation: "cluster.member.remove", TargetType: "cluster_member", TargetName: assignment.PrincipalID, Success: true}
	if err := store.DeleteClusterUserAssignmentWithAudit(ctx, assignment.PrincipalSource, assignment.PrincipalID, assignment.ClusterID, deleteEvent); err != nil {
		t.Fatalf("delete assignment: %v", err)
	}
	fallback, err := store.GetSessionCluster(ctx, "session-user-1", "fallback")
	if err != nil || fallback.ID != "fallback" {
		t.Fatalf("removed member selection was not cleared: cluster=%#v err=%v", fallback, err)
	}
}

func TestSaveClusterConfigurationWithAudit(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	defer store.Close()
	cluster := Cluster{ID: "tls-cluster", Name: "TLS", BootstrapServers: "kafka:9092", KafkaVersion: "4.0.0", Enabled: true}
	if err := store.UpsertCluster(ctx, cluster); err != nil {
		t.Fatalf("create cluster: %v", err)
	}
	for _, material := range []CertificateMaterial{{ID: "team-ca", Kind: "ca"}, {ID: "team-client", Kind: "client-cert"}, {ID: "team-key", Kind: "client-key"}} {
		if err := store.CreateCertificateMaterial(ctx, material); err != nil {
			t.Fatalf("create TLS material: %v", err)
		}
	}
	event := AuditEvent{Operation: "cluster.upsert", TargetType: "cluster", TargetName: cluster.ID, Success: true, RequestJSON: `{"id":"tls-cluster"}`}
	cluster.TLSEnabled = true
	cluster.SASLMechanism = "SCRAM-SHA-512"
	materials := ClusterTLSMaterials{CARef: "team-ca", ClientCertRef: "team-client", ClientKeyRef: "team-key"}
	credentials := &KafkaSecret{Username: "alice", Password: "top-secret", SCRAMAuthzID: "team-a"}
	if err := store.SaveClusterConfigurationWithAudit(ctx, cluster, materials, credentials, event); err != nil {
		t.Fatalf("set TLS refs: %v", err)
	}
	stored, err := store.GetCluster(ctx, cluster.ID)
	if err != nil {
		t.Fatalf("get cluster: %v", err)
	}
	secret, err := store.GetKafkaSecret(ctx, stored.SecretRef)
	if err != nil {
		t.Fatalf("get secret: %v", err)
	}
	if secret.TLSCARef != "team-ca" || secret.TLSClientCertRef != "team-client" || secret.TLSClientKeyRef != "team-key" {
		t.Fatalf("unexpected TLS refs: %#v", secret)
	}
	if secret.Username != "alice" || secret.Password != "top-secret" || secret.SCRAMAuthzID != "team-a" {
		t.Fatal("unexpected SASL credentials")
	}
	events, err := store.ListAuditEvents(ctx, 10)
	if err != nil || len(events) != 1 || strings.Contains(events[0].RequestJSON, "alice") || strings.Contains(events[0].RequestJSON, "top-secret") {
		t.Fatalf("credentials leaked or audit missing: events=%#v err=%v", events, err)
	}
}

func TestSaveClusterConfigurationWithAuditRollsBackInvalidTLSReference(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	defer store.Close()

	cluster := Cluster{ID: "atomic-tls", Name: "Before", BootstrapServers: "kafka:9092", KafkaVersion: "4.0.0", Enabled: true}
	if err := store.UpsertCluster(ctx, cluster); err != nil {
		t.Fatalf("create cluster: %v", err)
	}
	if err := store.CreateCertificateMaterial(ctx, CertificateMaterial{ID: "client-only", Kind: "client-cert"}); err != nil {
		t.Fatalf("create certificate material: %v", err)
	}

	cluster.Name = "After"
	cluster.TLSEnabled = true
	event := AuditEvent{Operation: "cluster.upsert", TargetType: "cluster", TargetName: cluster.ID, Success: true}
	err := store.SaveClusterConfigurationWithAudit(ctx, cluster, ClusterTLSMaterials{CARef: "client-only"}, nil, event)
	if err == nil {
		t.Fatal("expected invalid CA material kind to fail")
	}
	stored, getErr := store.GetCluster(ctx, cluster.ID)
	if getErr != nil {
		t.Fatalf("get cluster: %v", getErr)
	}
	if stored.Name != "Before" || stored.TLSEnabled || stored.SecretRef != "" {
		t.Fatalf("failed configuration changed stored cluster: %#v", stored)
	}
	events, listErr := store.ListAuditEvents(ctx, 10)
	if listErr != nil {
		t.Fatalf("list audit events: %v", listErr)
	}
	if len(events) != 0 {
		t.Fatalf("failed transaction persisted success audit: %#v", events)
	}
}

func TestSaveClusterWithSecretIsAtomic(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	defer store.Close()

	secret := KafkaSecret{
		Ref:      LocalKafkaSecretRef(""),
		Username: "user",
		Password: "pass",
	}
	err := store.SaveClusterWithSecret(ctx, Cluster{
		ID:               "",
		Name:             "Broken",
		BootstrapServers: "localhost:9092",
		KafkaVersion:     "4.0.0",
		SecretRef:        secret.Ref,
	}, &secret)
	if err == nil {
		t.Fatal("expected invalid cluster error")
	}
	if _, gotErr := store.GetKafkaSecret(ctx, secret.Ref); !errors.Is(gotErr, ErrNotFound) {
		t.Fatalf("expected secret not to be saved, got %v", gotErr)
	}
}

func TestSaveClusterWithSecretPersistsBothInTransaction(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	defer store.Close()

	secret := KafkaSecret{
		Ref:               LocalKafkaSecretRef("local"),
		Username:          "user",
		Password:          "pass",
		OAuthTokenURL:     "https://identity.example/token",
		OAuthClientID:     "client",
		OAuthClientSecret: "secret",
	}
	cluster := Cluster{
		ID:               "local",
		Name:             "Local",
		BootstrapServers: "localhost:9092",
		KafkaVersion:     "4.0.0",
		SecretRef:        secret.Ref,
		Enabled:          true,
	}
	if err := store.SaveClusterWithSecret(ctx, cluster, &secret); err != nil {
		t.Fatalf("save cluster with secret: %v", err)
	}
	gotCluster, err := store.GetCluster(ctx, "local")
	if err != nil {
		t.Fatalf("get cluster: %v", err)
	}
	if gotCluster.SecretRef != secret.Ref {
		t.Fatalf("cluster secret ref = %q, want %q", gotCluster.SecretRef, secret.Ref)
	}
	gotSecret, err := store.GetKafkaSecret(ctx, secret.Ref)
	if err != nil {
		t.Fatalf("get kafka secret: %v", err)
	}
	if gotSecret.Username != secret.Username || gotSecret.Password != secret.Password || gotSecret.OAuthClientSecret != secret.OAuthClientSecret {
		t.Fatalf("unexpected secret: %#v", gotSecret)
	}
}

func TestDeleteClusterWithLocalSecretDeletesOwnedSecret(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	defer store.Close()

	secret := KafkaSecret{Ref: LocalKafkaSecretRef("local"), Username: "user"}
	cluster := Cluster{
		ID:               "local",
		Name:             "Local",
		BootstrapServers: "localhost:9092",
		KafkaVersion:     "4.0.0",
		SecretRef:        secret.Ref,
		Enabled:          true,
	}
	if err := store.SaveClusterWithSecret(ctx, cluster, &secret); err != nil {
		t.Fatalf("save cluster with secret: %v", err)
	}
	if err := store.DeleteClusterWithLocalSecret(ctx, cluster); err != nil {
		t.Fatalf("delete cluster with local secret: %v", err)
	}
	if _, err := store.GetCluster(ctx, cluster.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected deleted cluster to be missing, got %v", err)
	}
	if _, err := store.GetKafkaSecret(ctx, secret.Ref); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected local secret to be deleted, got %v", err)
	}
}

func TestDeleteClusterWithLocalSecretKeepsNonOwnedSecret(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	defer store.Close()

	secret := KafkaSecret{Ref: LocalKafkaSecretRef("shared"), Username: "user"}
	cluster := Cluster{
		ID:               "local",
		Name:             "Local",
		BootstrapServers: "localhost:9092",
		KafkaVersion:     "4.0.0",
		SecretRef:        secret.Ref,
		Enabled:          true,
	}
	if err := store.UpsertKafkaSecret(ctx, secret); err != nil {
		t.Fatalf("upsert kafka secret: %v", err)
	}
	if err := store.UpsertCluster(ctx, cluster); err != nil {
		t.Fatalf("upsert cluster: %v", err)
	}
	if err := store.DeleteClusterWithLocalSecret(ctx, cluster); err != nil {
		t.Fatalf("delete cluster with local secret: %v", err)
	}
	if _, err := store.GetKafkaSecret(ctx, secret.Ref); err != nil {
		t.Fatalf("expected non-owned secret to remain, got %v", err)
	}
}

func TestDeleteClusterNotFound(t *testing.T) {
	store := openTestStore(t)
	defer store.Close()

	err := store.DeleteCluster(context.Background(), "missing")
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}

func TestClusterExportImportOmitsSecretRef(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	defer store.Close()

	if err := store.UpsertCluster(ctx, Cluster{
		ID:               "local",
		Name:             "Local",
		BootstrapServers: "localhost:9092",
		KafkaVersion:     "4.0.0",
		SecretRef:        "os-keyring:kafka/local",
		ReadOnly:         true,
		Enabled:          true,
	}); err != nil {
		t.Fatalf("upsert cluster: %v", err)
	}
	if err := store.UpsertPlatformEndpoint(ctx, PlatformEndpoint{
		ID: "local:ksqldb:default", ClusterID: "local", Kind: PlatformKSQLDB, Name: "Default", URL: "http://localhost:8088",
		Enabled: true, Default: true, RequestTimeout: 10 * time.Second, RowLimit: 500, ByteLimit: 32 << 20,
	}); err != nil {
		t.Fatalf("upsert exported endpoint: %v", err)
	}

	exported, err := store.ExportClusterSettings(ctx)
	if err != nil {
		t.Fatalf("export clusters: %v", err)
	}
	if len(exported) != 1 {
		t.Fatalf("expected 1 exported cluster, got %d", len(exported))
	}

	target := openTestStore(t)
	defer target.Close()
	if err := target.ImportClusterSettings(ctx, exported); err != nil {
		t.Fatalf("import clusters: %v", err)
	}

	imported, err := target.GetCluster(ctx, "local")
	if err != nil {
		t.Fatalf("get imported cluster: %v", err)
	}
	if imported.SecretRef != "" {
		t.Fatalf("expected secret ref to be omitted from export/import, got %q", imported.SecretRef)
	}
	importedEndpoints, err := target.ListPlatformEndpoints(ctx, "local", PlatformKSQLDB)
	if err != nil || len(importedEndpoints) != 1 || importedEndpoints[0].URL != "http://localhost:8088" || importedEndpoints[0].CredentialRef != "" {
		t.Fatalf("unexpected imported endpoints: %#v err=%v", importedEndpoints, err)
	}
	if !imported.ReadOnly || !imported.Enabled {
		t.Fatalf("unexpected imported flags: %#v", imported)
	}
}

func TestGetClusterNotFound(t *testing.T) {
	store := openTestStore(t)
	defer store.Close()

	_, err := store.GetCluster(context.Background(), "missing")
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}
