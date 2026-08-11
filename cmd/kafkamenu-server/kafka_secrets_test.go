package main

import (
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestClusterSecretFromStorageMapsLogicalTLSReferences(t *testing.T) {
	secret, err := clusterSecretFromStorage(storage.KafkaSecret{
		Username:            "user",
		Password:            "password",
		OAuthExtensionsJSON: `{"logical_cluster":"lkc"}`,
		TLSCARef:            "team-a-ca",
		TLSClientCertRef:    "team-a-client",
		TLSClientKeyRef:     "team-a-client",
	})
	if err != nil {
		t.Fatalf("map stored Kafka secret: %v", err)
	}
	if secret.TLSCARef != "team-a-ca" || secret.TLSClientCertRef != "team-a-client" || secret.TLSClientKeyRef != "team-a-client" {
		t.Fatalf("unexpected TLS reference mapping: %#v", secret)
	}
	if secret.OAuthExtensions["logical_cluster"] != "lkc" {
		t.Fatalf("unexpected OAuth extensions: %#v", secret.OAuthExtensions)
	}
}

func TestClusterSecretFromStorageRejectsInvalidOAuthExtensions(t *testing.T) {
	_, err := clusterSecretFromStorage(storage.KafkaSecret{OAuthExtensionsJSON: `{not-json}`})
	if err == nil {
		t.Fatal("expected invalid OAuth extensions to fail")
	}
}
