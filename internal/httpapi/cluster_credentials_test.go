package httpapi

import (
	"context"
	"strings"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestUnchangedSASLEditKeepsSavedCredentials(t *testing.T) {
	cluster := storage.Cluster{ID: "secured", SASLMechanism: kafka.SASLMechanismPlain, SecretRef: storage.LocalKafkaSecretRef("secured")}
	store := newFakeClusterStore(cluster)
	store.kafkaSecrets[cluster.SecretRef] = storage.KafkaSecret{Ref: cluster.SecretRef, Username: "alice", Password: "test-value"}
	server := New(Options{Clusters: store})

	replacement, candidate, err := server.clusterSASLCredentials(context.Background(), ClusterRequest{}, cluster, cluster)
	if err != nil {
		t.Fatalf("load existing credentials: %v", err)
	}
	if replacement != nil || candidate.Username != "alice" || candidate.Password != "test-value" {
		t.Fatal("unchanged edit did not retain saved credentials")
	}
}

func TestWebCredentialsMapManagedGSSAPIReferences(t *testing.T) {
	materials := &fakeKerberosMaterialStore{materials: map[string]storage.KerberosMaterial{
		"team-config": {ID: "team-config", Kind: "config"},
		"team-keytab": {ID: "team-keytab", Kind: "keytab"},
	}}
	server := New(Options{Clusters: newFakeClusterStore(), KerberosMaterials: materials})
	request := ClusterRequest{SASLCredentials: &SASLCredentialsRequest{
		Username: "alice", KerberosRealm: "EXAMPLE.COM", KerberosService: "kafka",
		KerberosConfigRef: "team-config", KerberosAuthType: kafka.KerberosAuthKeytab,
		KerberosKeytabRef: "team-keytab",
	}}
	replacement, candidate, err := server.clusterSASLCredentials(context.Background(), request, storage.Cluster{}, storage.Cluster{SASLMechanism: kafka.SASLMechanismGSSAPI})
	if err != nil {
		t.Fatalf("map GSSAPI credentials: %v", err)
	}
	if replacement == nil || replacement.KerberosConfigRef != "team-config" || replacement.KerberosKeytabRef != "team-keytab" {
		t.Fatalf("unexpected stored GSSAPI credentials: %#v", replacement)
	}
	if candidate.KerberosAuthType != kafka.KerberosAuthKeytab || candidate.KerberosRealm != "EXAMPLE.COM" {
		t.Fatalf("unexpected candidate GSSAPI credentials: %#v", candidate)
	}

	request.SASLCredentials.KerberosConfigRef = "team-keytab"
	if _, _, err := server.clusterSASLCredentials(context.Background(), request, storage.Cluster{}, storage.Cluster{SASLMechanism: kafka.SASLMechanismGSSAPI}); err == nil || !strings.Contains(err.Error(), "expected config") {
		t.Fatalf("wrong GSSAPI material type error = %v", err)
	}
}

func TestWebCredentialsRejectMechanismlessPayload(t *testing.T) {
	server := New(Options{Clusters: newFakeClusterStore()})
	request := ClusterRequest{SASLCredentials: &SASLCredentialsRequest{Username: "alice", Password: "test-value"}}
	if _, _, err := server.clusterSASLCredentials(context.Background(), request, storage.Cluster{}, storage.Cluster{}); err == nil || !strings.Contains(err.Error(), "require a SASL mechanism") {
		t.Fatalf("mechanismless credentials error = %v", err)
	}
}

func TestWebCredentialsMapOAuthClientCredentials(t *testing.T) {
	server := New(Options{Clusters: newFakeClusterStore()})
	request := ClusterRequest{SASLCredentials: &SASLCredentialsRequest{
		OAuthTokenURL: "https://identity.example/token", OAuthClientID: "client",
		OAuthClientSecret: "secret", OAuthScopes: []string{"kafka.read"},
		OAuthExtensions: map[string]string{"logical_cluster": "lkc"},
	}}
	replacement, candidate, err := server.clusterSASLCredentials(context.Background(), request, storage.Cluster{}, storage.Cluster{SASLMechanism: kafka.SASLMechanismOAuthBearer})
	if err != nil {
		t.Fatalf("map OAuth credentials: %v", err)
	}
	if replacement == nil || replacement.OAuthClientSecret != "secret" || replacement.OAuthScopesJSON != `["kafka.read"]` {
		t.Fatalf("unexpected stored credentials: %#v", replacement)
	}
	if candidate.OAuthTokenURL != "https://identity.example/token" || candidate.OAuthClientID != "client" || candidate.OAuthClientSecret != "secret" || len(candidate.OAuthScopes) != 1 || candidate.OAuthExtensions["logical_cluster"] != "lkc" {
		t.Fatalf("unexpected candidate credentials: %#v", candidate)
	}
}
