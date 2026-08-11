package storage

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestPostgresRepositoriesIntegration(t *testing.T) {
	dsn := postgresTestDSN(t)

	ctx := context.Background()
	store, err := OpenDatabaseURL(ctx, dsn)
	if err != nil {
		t.Fatalf("open postgres database URL: %v", err)
	}
	defer store.Close()

	suffix := time.Now().UTC().UnixNano()
	clusterID := fmt.Sprintf("pg-repository-%d", suffix)
	secretRef := LocalKafkaSecretRef(clusterID)
	settingKey := fmt.Sprintf("test.postgres.%d", suffix)
	auditOperation := fmt.Sprintf("test.postgres.%d", suffix)

	secret := KafkaSecret{
		Ref:               secretRef,
		Username:          "pg-user",
		Password:          "pg-pass",
		OAuthTokenURL:     "https://identity.example/token",
		OAuthClientID:     "pg-client",
		OAuthClientSecret: "pg-secret",
	}
	cluster := Cluster{
		ID:               clusterID,
		Name:             "Postgres Repository",
		BootstrapServers: "localhost:9092",
		KafkaVersion:     "4.0.0",
		SecretRef:        secretRef,
		TLSEnabled:       true,
		ReadOnly:         true,
		Enabled:          true,
	}

	if err := store.SaveClusterWithSecret(ctx, cluster, &secret); err != nil {
		t.Fatalf("save cluster with secret: %v", err)
	}
	gotCluster, err := store.GetCluster(ctx, clusterID)
	if err != nil {
		t.Fatalf("get cluster: %v", err)
	}
	if gotCluster.SecretRef != secretRef || !gotCluster.TLSEnabled || !gotCluster.ReadOnly || !gotCluster.Enabled {
		t.Fatalf("unexpected postgres cluster: %#v", gotCluster)
	}
	if gotCluster.CreatedAt.IsZero() || gotCluster.UpdatedAt.IsZero() {
		t.Fatalf("postgres cluster timestamps were not scanned: %#v", gotCluster)
	}

	clusters, err := store.ListClusters(ctx)
	if err != nil {
		t.Fatalf("list clusters: %v", err)
	}
	if !clusterListContains(clusters, clusterID) {
		t.Fatalf("postgres cluster list does not contain %q", clusterID)
	}

	gotSecret, err := store.GetKafkaSecret(ctx, secretRef)
	if err != nil {
		t.Fatalf("get kafka secret: %v", err)
	}
	if gotSecret.Username != secret.Username || gotSecret.Password != secret.Password || gotSecret.OAuthClientSecret != secret.OAuthClientSecret {
		t.Fatalf("unexpected postgres secret: %#v", gotSecret)
	}
	if gotSecret.CreatedAt.IsZero() || gotSecret.UpdatedAt.IsZero() {
		t.Fatalf("postgres secret timestamps were not scanned: %#v", gotSecret)
	}

	if err := store.SetSetting(ctx, settingKey, "postgres"); err != nil {
		t.Fatalf("set setting: %v", err)
	}
	gotSetting, err := store.GetSetting(ctx, settingKey)
	if err != nil {
		t.Fatalf("get setting: %v", err)
	}
	if gotSetting != "postgres" {
		t.Fatalf("setting = %q, want postgres", gotSetting)
	}

	auditID, err := store.RecordAuditEvent(ctx, AuditEvent{
		PrincipalSource: "local",
		PrincipalID:     "integration",
		Operation:       auditOperation,
		ClusterID:       clusterID,
		ClusterName:     cluster.Name,
		TargetType:      "cluster",
		TargetName:      cluster.Name,
		Success:         true,
	})
	if err != nil {
		t.Fatalf("record audit event: %v", err)
	}
	if auditID == 0 {
		t.Fatal("expected postgres audit event id")
	}
	events, err := store.ListAuditEvents(ctx, 1000)
	if err != nil {
		t.Fatalf("list audit events: %v", err)
	}
	if !auditListContains(events, auditID, auditOperation) {
		t.Fatalf("postgres audit list does not contain id=%d operation=%q", auditID, auditOperation)
	}

	if err := store.DeleteClusterWithLocalSecret(ctx, gotCluster); err != nil {
		t.Fatalf("delete cluster with local secret: %v", err)
	}
	if _, err := store.GetCluster(ctx, clusterID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected deleted postgres cluster to be missing, got %v", err)
	}
	if _, err := store.GetKafkaSecret(ctx, secretRef); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected deleted postgres secret to be missing, got %v", err)
	}
}

func clusterListContains(clusters []Cluster, id string) bool {
	for _, cluster := range clusters {
		if cluster.ID == id {
			return true
		}
	}
	return false
}

func auditListContains(events []AuditEvent, id int64, operation string) bool {
	for _, event := range events {
		if event.ID == id && event.Operation == operation && event.Success {
			return true
		}
	}
	return false
}
