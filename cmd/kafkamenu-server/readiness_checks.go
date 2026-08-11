package main

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/ksqldb"
	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type readinessKafka interface {
	TestConnection(context.Context, kafka.ClusterConfig) (kafka.ClusterInfo, error)
}

type readinessSchemaRegistry interface {
	ListSubjects(context.Context, schemaregistry.Config) ([]schemaregistry.Subject, error)
}

type readinessKSQLDB interface {
	ServerInfo(context.Context, ksqldb.Config) (ksqldb.ServerInfo, error)
}

func configureReadiness(cfg serverConfig, deps serverDependencies, kafkaService readinessKafka, schemaService readinessSchemaRegistry, ksqlService readinessKSQLDB) readinessDependencies {
	readiness := deps.Readiness
	readiness.Timeout = cfg.ReadinessTimeout
	if cfg.RequireKafkaReadiness {
		readiness.Checks = append(readiness.Checks, func(ctx context.Context) error {
			cluster, _, _, err := readinessDefaultCluster(ctx, cfg, deps.store)
			if err != nil {
				return err
			}
			_, err = kafkaService.TestConnection(ctx, cluster)
			return err
		})
	}
	if cfg.RequireSchemaReadiness {
		readiness.Checks = append(readiness.Checks, func(ctx context.Context) error {
			_, schemaURL, _, err := readinessDefaultCluster(ctx, cfg, deps.store)
			if err != nil {
				return err
			}
			if strings.TrimSpace(schemaURL) == "" {
				return fmt.Errorf("schema registry URL is not configured")
			}
			_, err = schemaService.ListSubjects(ctx, schemaregistry.Config{URL: schemaURL, Timeout: cfg.ReadinessTimeout})
			return err
		})
	}
	if cfg.RequireKSQLReadiness {
		readiness.Checks = append(readiness.Checks, func(ctx context.Context) error {
			_, _, ksqlURL, err := readinessDefaultCluster(ctx, cfg, deps.store)
			if err != nil {
				return err
			}
			if strings.TrimSpace(ksqlURL) == "" {
				return fmt.Errorf("ksqlDB URL is not configured")
			}
			_, err = ksqlService.ServerInfo(ctx, ksqldb.Config{URL: ksqlURL, Timeout: cfg.ReadinessTimeout})
			return err
		})
	}
	return readiness
}

func readinessDefaultCluster(ctx context.Context, cfg serverConfig, store *storage.Store) (kafka.ClusterConfig, string, string, error) {
	if store == nil {
		return cfg.KafkaCluster, cfg.SchemaURL, cfg.KSQLDBURL, nil
	}
	cluster, err := store.GetCluster(ctx, cfg.KafkaCluster.ID)
	if err != nil || !cluster.Enabled {
		clusters, listErr := store.ListClusters(ctx)
		if listErr != nil {
			return kafka.ClusterConfig{}, "", "", fmt.Errorf("list readiness clusters: %w", listErr)
		}
		cluster = storage.Cluster{}
		for _, candidate := range clusters {
			if candidate.Enabled {
				cluster = candidate
				break
			}
		}
		if cluster.ID == "" {
			return kafka.ClusterConfig{}, "", "", fmt.Errorf("no enabled readiness cluster is configured")
		}
	}
	kafkaConfig, err := kafka.ConfigFromStoredClusterChecked(cluster, cfg.ReadinessTimeout)
	if err != nil {
		return kafka.ClusterConfig{}, "", "", fmt.Errorf("readiness cluster %s: %w", cluster.ID, err)
	}
	schemaURL, err := defaultReadinessEndpoint(ctx, store, cluster.ID, storage.PlatformSchemaRegistry)
	if err != nil {
		return kafka.ClusterConfig{}, "", "", err
	}
	ksqlURL, err := defaultReadinessEndpoint(ctx, store, cluster.ID, storage.PlatformKSQLDB)
	if err != nil {
		return kafka.ClusterConfig{}, "", "", err
	}
	return kafkaConfig, schemaURL, ksqlURL, nil
}

func defaultReadinessEndpoint(ctx context.Context, store *storage.Store, clusterID string, kind storage.PlatformEndpointKind) (string, error) {
	endpoint, err := store.GetDefaultPlatformEndpoint(ctx, clusterID, kind)
	if errors.Is(err, storage.ErrNotFound) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("load readiness %s endpoint: %w", kind, err)
	}
	return endpoint.URL, nil
}
