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

type certificateMetadataStore interface {
	GetCertificateMaterial(context.Context, string) (storage.CertificateMaterial, error)
	CreateCertificateMaterialWithAudit(context.Context, storage.CertificateMaterial, storage.AuditEvent) error
	TouchCertificateMaterialWithAudit(context.Context, string, storage.AuditEvent) error
	DeleteCertificateMaterialWithAudit(context.Context, string, storage.AuditEvent) error
	ListClustersUsingCertificate(context.Context, string) ([]storage.Cluster, error)
}

type certificateConnectionTester interface {
	TestConnection(context.Context, kafka.ClusterConfig) (kafka.ClusterInfo, error)
}

type certificateManager struct {
	volume  *secrets.CertificateVolume
	store   certificateMetadataStore
	tester  certificateConnectionTester
	timeout time.Duration
	mu      sync.Mutex
}

func newCertificateManager(volume *secrets.CertificateVolume, store certificateMetadataStore, tester certificateConnectionTester, timeout time.Duration) *certificateManager {
	if volume == nil || store == nil {
		return nil
	}
	return &certificateManager{volume: volume, store: store, tester: tester, timeout: timeout}
}

func (m *certificateManager) Add(ctx context.Context, id, kind string, material []byte, event storage.AuditEvent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	certificateKind := secrets.CertificateKind(kind)
	return m.volume.AddWithCommit(id, certificateKind, material, func() error {
		return m.store.CreateCertificateMaterialWithAudit(ctx, storage.CertificateMaterial{ID: id, Kind: kind}, event)
	})
}

func (m *certificateManager) Replace(ctx context.Context, id string, material []byte, event storage.AuditEvent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	metadata, err := m.store.GetCertificateMaterial(ctx, id)
	if err != nil {
		return err
	}
	return m.volume.ReplaceWithCommit(id, secrets.CertificateKind(metadata.Kind), material, func() error {
		clusters, err := m.store.ListClustersUsingCertificate(ctx, id)
		if err != nil {
			return err
		}
		for _, cluster := range clusters {
			if !cluster.Enabled || !cluster.TLSEnabled || m.tester == nil {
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
		return m.store.TouchCertificateMaterialWithAudit(ctx, id, event)
	})
}

func (m *certificateManager) Delete(ctx context.Context, id string, event storage.AuditEvent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	metadata, err := m.store.GetCertificateMaterial(ctx, id)
	if err != nil {
		return err
	}
	if metadata.ReferenceCount > 0 {
		return storage.ErrCertificateMaterialInUse
	}
	if err := m.volume.DeleteWithCommit(id, secrets.CertificateKind(metadata.Kind), func() error {
		return m.store.DeleteCertificateMaterialWithAudit(ctx, id, event)
	}); err != nil {
		return fmt.Errorf("delete certificate material: %w", err)
	}
	return nil
}
