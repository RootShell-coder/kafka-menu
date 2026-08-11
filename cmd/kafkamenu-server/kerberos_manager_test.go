package main

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/secrets"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestKerberosManagerReplacementPreflightRollsBackAndDeleteGuardsReferences(t *testing.T) {
	volume, err := secrets.OpenKerberosVolume(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	store := &fakeKerberosMetadataStore{materials: map[string]storage.KerberosMaterial{}, clusters: []storage.Cluster{{ID: "secured", Name: "Secured", BootstrapServers: "kafka:9092", KafkaVersion: "4.0.0", SASLMechanism: kafka.SASLMechanismGSSAPI, Enabled: true}}}
	tester := &fakeKerberosConnectionTester{err: errors.New("candidate authentication failed")}
	manager := newKerberosManager(volume, store, tester, time.Second)
	oldConfig := []byte("[libdefaults]\n default_realm = OLD.EXAMPLE\n")
	newConfig := []byte("[libdefaults]\n default_realm = NEW.EXAMPLE\n")
	event := storage.AuditEvent{Operation: "kerberos.test", Success: true}
	if err := manager.Add(context.Background(), "team-config", "config", oldConfig, event); err != nil {
		t.Fatal(err)
	}
	store.materials["team-config"] = storage.KerberosMaterial{ID: "team-config", Kind: "config", ReferenceCount: 1}
	if err := manager.Replace(context.Background(), "team-config", newConfig, event); err == nil {
		t.Fatal("failed candidate replacement was accepted")
	}
	path, _, _, err := volume.ResolveKerberosPaths("team-config", "", "")
	if err != nil {
		t.Fatal(err)
	}
	content, err := os.ReadFile(path)
	if err != nil || string(content) != string(oldConfig) || tester.calls != 1 || store.touchCalls != 0 {
		t.Fatalf("content=%q tester calls=%d touch calls=%d err=%v", content, tester.calls, store.touchCalls, err)
	}
	if err := manager.Delete(context.Background(), "team-config", event); !errors.Is(err, storage.ErrKerberosMaterialInUse) {
		t.Fatalf("delete referenced error=%v", err)
	}
	metadata := store.materials["team-config"]
	metadata.ReferenceCount = 0
	store.materials["team-config"] = metadata
	if err := manager.Delete(context.Background(), "team-config", event); err != nil {
		t.Fatalf("delete unreferenced: %v", err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("deleted file still exists: %v", err)
	}
}

type fakeKerberosMetadataStore struct {
	materials  map[string]storage.KerberosMaterial
	clusters   []storage.Cluster
	touchCalls int
}

func (s *fakeKerberosMetadataStore) GetKerberosMaterial(_ context.Context, id string) (storage.KerberosMaterial, error) {
	material, ok := s.materials[id]
	if !ok {
		return storage.KerberosMaterial{}, storage.ErrNotFound
	}
	return material, nil
}
func (s *fakeKerberosMetadataStore) CreateKerberosMaterialWithAudit(_ context.Context, material storage.KerberosMaterial, _ storage.AuditEvent) error {
	if _, exists := s.materials[material.ID]; exists {
		return errors.New("already exists")
	}
	s.materials[material.ID] = material
	return nil
}
func (s *fakeKerberosMetadataStore) TouchKerberosMaterialWithAudit(context.Context, string, storage.AuditEvent) error {
	s.touchCalls++
	return nil
}
func (s *fakeKerberosMetadataStore) DeleteKerberosMaterialWithAudit(_ context.Context, id string, _ storage.AuditEvent) error {
	delete(s.materials, id)
	return nil
}
func (s *fakeKerberosMetadataStore) ListClustersUsingKerberosMaterial(context.Context, string) ([]storage.Cluster, error) {
	return append([]storage.Cluster(nil), s.clusters...), nil
}

type fakeKerberosConnectionTester struct {
	calls int
	err   error
}

func (t *fakeKerberosConnectionTester) TestConnection(context.Context, kafka.ClusterConfig) (kafka.ClusterInfo, error) {
	t.calls++
	return kafka.ClusterInfo{}, t.err
}
