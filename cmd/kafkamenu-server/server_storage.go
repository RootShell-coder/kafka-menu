package main

import (
	"context"
	"strings"

	"github.com/RootShell-coder/kafka-menu/internal/identity"
	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/secrets"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type serverDependencies struct {
	Readiness    readinessDependencies
	store        *storage.Store
	certificates *secrets.CertificateVolume
	kerberos     *secrets.KerberosVolume
	kafkaSecrets kafka.SecretResolver
	oidc         *identity.OIDCSessionManager
}

func openServerDependencies(ctx context.Context, cfg serverConfig) (serverDependencies, error) {
	var certificates *secrets.CertificateVolume
	if cfg.CertificateVolumeDir != "" {
		var err error
		certificates, err = secrets.OpenCertificateVolume(cfg.CertificateVolumeDir)
		if err != nil {
			return serverDependencies{}, err
		}
	}
	var kerberos *secrets.KerberosVolume
	if cfg.KerberosVolumeDir != "" {
		var err error
		kerberos, err = secrets.OpenKerberosVolume(cfg.KerberosVolumeDir)
		if err != nil {
			return serverDependencies{}, err
		}
	}
	databaseURL := strings.TrimSpace(cfg.DatabaseURL)
	var store *storage.Store
	if databaseURL != "" {
		var err error
		store, err = storage.OpenDatabaseURL(ctx, databaseURL)
		if err != nil {
			return serverDependencies{}, err
		}
		if err := reconcileBuiltinAccessRoles(ctx, store); err != nil {
			_ = store.Close()
			return serverDependencies{}, err
		}
		if cfg.InitialClusterSeed {
			if err := seedInitialCluster(ctx, store, cfg); err != nil {
				_ = store.Close()
				return serverDependencies{}, err
			}
		}
	}
	oidcSessions, err := openOIDCSessions(ctx, cfg)
	if err != nil {
		if store != nil {
			_ = store.Close()
		}
		return serverDependencies{}, err
	}
	dependencies := serverDependencies{
		store:        store,
		certificates: certificates,
		kerberos:     kerberos,
		kafkaSecrets: newKafkaSecretResolver(store),
		oidc:         oidcSessions,
	}
	if store != nil {
		dependencies.Readiness.Database = store.DB()
	}
	return dependencies, nil
}

func (d serverDependencies) Close() error {
	if d.store == nil {
		return nil
	}
	return d.store.Close()
}
