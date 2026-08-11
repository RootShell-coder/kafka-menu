package storage

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestPlatformCredentialLifecycleIsAtomicWithEndpointAudit(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	defer store.Close()

	cluster := Cluster{ID: "credential-cluster", Name: "Credential cluster", BootstrapServers: "kafka:9092", KafkaVersion: "4.0.0", Enabled: true}
	if err := store.UpsertCluster(ctx, cluster); err != nil {
		t.Fatal(err)
	}
	endpoint := PlatformEndpoint{
		ID: "credential-ksql", ClusterID: cluster.ID, Kind: PlatformKSQLDB, Name: "Secured", URL: "http://ksql:8088",
		Enabled: true, Default: true, RequestTimeout: 5 * time.Second, RowLimit: 100, ByteLimit: 1 << 20,
	}
	credential := PlatformCredential{AuthType: "basic", Username: "operator", Password: "write-only-password"}
	event := AuditEvent{Operation: "platform.endpoint.create", TargetType: "platform_endpoint", TargetName: endpoint.ID, RequestJSON: `{"auth_type":"basic","credentials_configured":true}`, Success: true}
	if err := store.SavePlatformEndpointWithAudit(ctx, endpoint, &credential, false, event); err != nil {
		t.Fatal(err)
	}

	stored, err := store.GetPlatformEndpoint(ctx, endpoint.ID)
	if err != nil || stored.CredentialRef != LocalPlatformCredentialRef(endpoint.ID) {
		t.Fatalf("stored endpoint=%#v err=%v", stored, err)
	}
	secret, err := store.GetPlatformCredential(ctx, stored.CredentialRef)
	if err != nil || secret.Username != "operator" || secret.Password != "write-only-password" {
		t.Fatalf("stored credential metadata=%q/%q err=%v", secret.AuthType, secret.Username, err)
	}

	endpoint.Name = "Secured renamed"
	if err := store.SavePlatformEndpointWithAudit(ctx, endpoint, nil, false, event); err != nil {
		t.Fatal(err)
	}
	preserved, _ := store.GetPlatformEndpoint(ctx, endpoint.ID)
	if preserved.CredentialRef != stored.CredentialRef {
		t.Fatalf("credential ref was not preserved: %q", preserved.CredentialRef)
	}

	if err := store.SavePlatformEndpointWithAudit(ctx, endpoint, nil, true, event); err != nil {
		t.Fatal(err)
	}
	cleared, _ := store.GetPlatformEndpoint(ctx, endpoint.ID)
	if cleared.CredentialRef != "" {
		t.Fatalf("credential ref was not cleared: %q", cleared.CredentialRef)
	}
	if _, err := store.GetPlatformCredential(ctx, stored.CredentialRef); !errors.Is(err, ErrNotFound) {
		t.Fatalf("cleared credential lookup error=%v", err)
	}
}

func TestPlatformCredentialValidationRejectsMixedSecrets(t *testing.T) {
	err := validatePlatformCredential(PlatformCredential{
		Ref: "postgres:platform/test", AuthType: "basic", Username: "user", Password: "password", BearerToken: "token",
	})
	if err == nil {
		t.Fatal("expected mixed credential validation error")
	}
}

func TestNormalizedPlatformEndpointsOwnAllPlatformURLs(t *testing.T) {
	store := openTestStore(t)
	defer store.Close()
	var legacyColumns int
	err := store.DB().QueryRow(`SELECT COUNT(*) FROM information_schema.columns
WHERE table_schema = current_schema() AND table_name = 'clusters'
AND column_name IN ('schema_registry_url', 'ksqldb_url', 'kafka_connect_url')`).Scan(&legacyColumns)
	if err != nil {
		t.Fatal(err)
	}
	if legacyColumns != 0 {
		t.Fatalf("clusters still contains %d legacy platform URL columns", legacyColumns)
	}
}

func TestPlatformEndpointIDCannotMoveAcrossClusters(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	defer store.Close()
	for _, id := range []string{"owner-a", "owner-b"} {
		if err := store.UpsertCluster(ctx, Cluster{ID: id, Name: id, BootstrapServers: "kafka:9092", KafkaVersion: "4.0.0", Enabled: true}); err != nil {
			t.Fatal(err)
		}
	}
	endpoint := PlatformEndpoint{ID: "shared-id", ClusterID: "owner-a", Kind: PlatformKSQLDB, Name: "Owned", URL: "http://ksql-a:8088", Enabled: true, Default: true, RequestTimeout: time.Second, RowLimit: 100, ByteLimit: 1 << 20}
	if err := store.UpsertPlatformEndpoint(ctx, endpoint); err != nil {
		t.Fatal(err)
	}
	endpoint.ClusterID = "owner-b"
	endpoint.URL = "http://ksql-b:8088"
	if err := store.UpsertPlatformEndpoint(ctx, endpoint); err == nil {
		t.Fatal("expected cross-cluster endpoint move rejection")
	}
	stored, err := store.GetPlatformEndpoint(ctx, endpoint.ID)
	if err != nil || stored.ClusterID != "owner-a" || stored.URL != "http://ksql-a:8088" {
		t.Fatalf("endpoint ownership changed: %#v err=%v", stored, err)
	}
}
