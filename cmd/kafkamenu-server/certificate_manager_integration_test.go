package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/secrets"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type liveCertificateStore struct {
	materials map[string]storage.CertificateMaterial
	cluster   storage.Cluster
	touches   int
}

func (s *liveCertificateStore) GetCertificateMaterial(_ context.Context, id string) (storage.CertificateMaterial, error) {
	material, ok := s.materials[id]
	if !ok {
		return storage.CertificateMaterial{}, storage.ErrNotFound
	}
	return material, nil
}

func (s *liveCertificateStore) CreateCertificateMaterialWithAudit(_ context.Context, material storage.CertificateMaterial, _ storage.AuditEvent) error {
	s.materials[material.ID] = material
	return nil
}

func (s *liveCertificateStore) TouchCertificateMaterialWithAudit(_ context.Context, id string, _ storage.AuditEvent) error {
	if _, ok := s.materials[id]; !ok {
		return storage.ErrNotFound
	}
	s.touches++
	return nil
}

func (s *liveCertificateStore) DeleteCertificateMaterialWithAudit(_ context.Context, id string, _ storage.AuditEvent) error {
	delete(s.materials, id)
	return nil
}

func (s *liveCertificateStore) ListClustersUsingCertificate(_ context.Context, id string) ([]storage.Cluster, error) {
	material, ok := s.materials[id]
	if !ok || material.ReferenceCount == 0 {
		return nil, nil
	}
	return []storage.Cluster{s.cluster}, nil
}

type liveTLSSecretResolver struct{}

func (liveTLSSecretResolver) ResolveKafkaSecret(string) (kafka.ClusterSecret, error) {
	return kafka.ClusterSecret{TLSCARef: "live-ca", TLSClientCertRef: "live-client-cert", TLSClientKeyRef: "live-client-key"}, nil
}

func TestIntegrationCertificateManagerRealTLSLifecycle(t *testing.T) {
	bootstrap := os.Getenv("KAFKAMENU_INTEGRATION_CERTIFICATE_BOOTSTRAP")
	if bootstrap == "" {
		t.Skip("set KAFKAMENU_INTEGRATION_CERTIFICATE_BOOTSTRAP for live TLS lifecycle")
	}
	read := func(name string) []byte {
		t.Helper()
		path := os.Getenv(name)
		if path == "" {
			t.Fatalf("%s is required", name)
		}
		value, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		return value
	}
	ca := read("KAFKAMENU_INTEGRATION_CERTIFICATE_CA")
	clientCert := read("KAFKAMENU_INTEGRATION_CERTIFICATE_CLIENT_CERT")
	clientKey := read("KAFKAMENU_INTEGRATION_CERTIFICATE_CLIENT_KEY")
	wrongCA := read("KAFKAMENU_INTEGRATION_CERTIFICATE_WRONG_CA")
	wrongClientCert := read("KAFKAMENU_INTEGRATION_CERTIFICATE_WRONG_CLIENT_CERT")

	volumePath := filepath.Join(t.TempDir(), "certificates")
	volume, err := secrets.OpenCertificateVolume(volumePath)
	if err != nil {
		t.Fatal(err)
	}
	cluster := storage.Cluster{ID: "live-mtls", Name: "Live mTLS", BootstrapServers: bootstrap, KafkaVersion: "4.0.0", TLSEnabled: true, TLSServerName: "localhost", Enabled: true, SecretRef: "live-secret"}
	store := &liveCertificateStore{materials: make(map[string]storage.CertificateMaterial), cluster: cluster}
	service := kafka.NewService(kafka.SaramaAdminFactory{Secrets: liveTLSSecretResolver{}, TLS: volume})
	defer service.Close()
	manager := newCertificateManager(volume, store, service, 5*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	for _, item := range []struct {
		id, kind string
		value    []byte
	}{{"live-ca", string(secrets.CertificateCA), ca}, {"live-client-cert", string(secrets.CertificateClientCert), clientCert}, {"live-client-key", string(secrets.CertificateClientKey), clientKey}} {
		if err := manager.Add(ctx, item.id, item.kind, item.value, storage.AuditEvent{}); err != nil {
			t.Fatalf("add %s: %v", item.id, err)
		}
		material := store.materials[item.id]
		material.ReferenceCount = 1
		store.materials[item.id] = material
	}
	config, err := kafka.ConfigFromStoredClusterChecked(cluster, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.TestConnection(ctx, config); err != nil {
		t.Fatalf("initial mTLS connection: %v", err)
	}

	if err := manager.Replace(ctx, "live-ca", wrongCA, storage.AuditEvent{}); err == nil {
		t.Fatal("untrusted CA replacement unexpectedly succeeded")
	}
	if _, err := service.TestConnection(ctx, config); err != nil {
		t.Fatalf("CA rollback did not restore connection: %v", err)
	}
	if err := manager.Replace(ctx, "live-client-cert", wrongClientCert, storage.AuditEvent{}); err == nil {
		t.Fatal("mismatched client certificate replacement unexpectedly succeeded")
	}
	if _, err := service.TestConnection(ctx, config); err != nil {
		t.Fatalf("client certificate rollback did not restore connection: %v", err)
	}
	if err := manager.Replace(ctx, "live-ca", ca, storage.AuditEvent{}); err != nil {
		t.Fatalf("valid CA replacement: %v", err)
	}
	if store.touches != 1 {
		t.Fatalf("successful replacement audit commits = %d", store.touches)
	}

	if err := manager.Delete(ctx, "live-ca", storage.AuditEvent{}); !errors.Is(err, storage.ErrCertificateMaterialInUse) {
		t.Fatalf("referenced delete error = %v", err)
	}
	for id, material := range store.materials {
		material.ReferenceCount = 0
		store.materials[id] = material
	}
	for _, id := range []string{"live-client-key", "live-client-cert", "live-ca"} {
		if err := manager.Delete(ctx, id, storage.AuditEvent{}); err != nil {
			t.Fatalf("delete %s: %v", id, err)
		}
	}
	if _, _, err := volume.BuildTLSConfig("live-ca", "live-client-cert", "live-client-key"); err == nil {
		t.Fatal("deleted TLS materials remain readable")
	}
}
