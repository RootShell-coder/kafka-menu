package main

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/secrets"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type kerberosMetadataStore interface {
	GetKerberosMaterial(context.Context, string) (storage.KerberosMaterial, error)
	CreateKerberosMaterialWithAudit(context.Context, storage.KerberosMaterial, storage.AuditEvent) error
	TouchKerberosMaterialWithAudit(context.Context, string, storage.AuditEvent) error
	DeleteKerberosMaterialWithAudit(context.Context, string, storage.AuditEvent) error
	ListClustersUsingKerberosMaterial(context.Context, string) ([]storage.Cluster, error)
}

type kerberosManager struct {
	volume  *secrets.KerberosVolume
	store   kerberosMetadataStore
	tester  certificateConnectionTester
	timeout time.Duration
	mu      sync.Mutex
}

func newKerberosManager(volume *secrets.KerberosVolume, store kerberosMetadataStore, tester certificateConnectionTester, timeout time.Duration) *kerberosManager {
	if volume == nil || store == nil {
		return nil
	}
	return &kerberosManager{volume: volume, store: store, tester: tester, timeout: timeout}
}

func (m *kerberosManager) Add(ctx context.Context, id, kind string, material []byte, event storage.AuditEvent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.volume.AddWithCommit(id, secrets.KerberosMaterialKind(kind), material, func() error {
		return m.store.CreateKerberosMaterialWithAudit(ctx, storage.KerberosMaterial{ID: id, Kind: kind}, event)
	})
}

func (m *kerberosManager) Replace(ctx context.Context, id string, material []byte, event storage.AuditEvent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	metadata, err := m.store.GetKerberosMaterial(ctx, id)
	if err != nil {
		return err
	}
	return m.volume.ReplaceWithCommit(id, secrets.KerberosMaterialKind(metadata.Kind), material, func() error {
		clusters, err := m.store.ListClustersUsingKerberosMaterial(ctx, id)
		if err != nil {
			return err
		}
		for _, cluster := range clusters {
			if !cluster.Enabled || cluster.SASLMechanism != kafka.SASLMechanismGSSAPI || m.tester == nil {
				continue
			}
			cfg, err := kafka.ConfigFromStoredClusterChecked(cluster, m.timeout)
			if err != nil {
				return fmt.Errorf("replacement connection test configuration for cluster %s: %w", cluster.ID, err)
			}
			if _, err := m.tester.TestConnection(ctx, cfg); err != nil {
				return fmt.Errorf("replacement connection test failed for cluster %s: %w", cluster.ID, err)
			}
		}
		return m.store.TouchKerberosMaterialWithAudit(ctx, id, event)
	})
}

func (m *kerberosManager) Delete(ctx context.Context, id string, event storage.AuditEvent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	metadata, err := m.store.GetKerberosMaterial(ctx, id)
	if err != nil {
		return err
	}
	if metadata.ReferenceCount > 0 {
		return storage.ErrKerberosMaterialInUse
	}
	return m.volume.DeleteWithCommit(id, secrets.KerberosMaterialKind(metadata.Kind), func() error {
		return m.store.DeleteKerberosMaterialWithAudit(ctx, id, event)
	})
}
