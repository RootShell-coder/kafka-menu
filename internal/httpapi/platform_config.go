package httpapi

import (
	"context"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafkaconnect"
	"github.com/RootShell-coder/kafka-menu/internal/ksqldb"
	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func (s Server) schemaConfig(ctx context.Context) schemaregistry.Config {
	active := s.activeCluster(ctx)
	credential := active.SchemaCredential
	return schemaregistry.Config{
		URL: strings.TrimSpace(active.SchemaRegistryURL), Timeout: endpointTimeout(active.SchemaEndpoint, s.requestLimit),
		AuthType: credential.AuthType, Username: credential.Username, Password: credential.Password, BearerToken: credential.BearerToken,
	}
}

func (s Server) connectConfig(ctx context.Context) kafkaconnect.Config {
	active := s.activeCluster(ctx)
	credential := active.ConnectCredential
	return kafkaconnect.Config{
		URL: strings.TrimSpace(active.KafkaConnectURL), Timeout: endpointTimeout(active.ConnectEndpoint, s.requestLimit),
		AuthType: credential.AuthType, Username: credential.Username, Password: credential.Password, BearerToken: credential.BearerToken,
	}
}

func endpointTimeout(endpoint storage.PlatformEndpoint, fallback time.Duration) time.Duration {
	if endpoint.RequestTimeout > 0 {
		return endpoint.RequestTimeout
	}
	return fallback
}

func (s Server) requireKafkaConnect(ctx context.Context, errorMessage *string) bool {
	if s.connect == nil {
		*errorMessage = "Kafka Connect service is not configured"
		return false
	}
	if strings.TrimSpace(s.activeCluster(ctx).KafkaConnectURL) == "" {
		*errorMessage = "Kafka Connect URL is not configured"
		return false
	}
	return true
}

func (s Server) ksqlConfig(ctx context.Context) ksqldb.Config {
	active := s.activeCluster(ctx)
	credential := active.KSQLCredential
	return ksqldb.Config{
		URL: strings.TrimSpace(active.KSQLDBURL), Timeout: endpointTimeout(active.KSQLEndpoint, s.requestLimit),
		AuthType: credential.AuthType, Username: credential.Username,
		Password: credential.Password, BearerToken: credential.BearerToken,
	}
}

func (s Server) requireSchemaRegistry(ctx context.Context, errorMessage *string) bool {
	if s.schema == nil {
		*errorMessage = "schema registry service is not configured"
		return false
	}
	if strings.TrimSpace(s.activeCluster(ctx).SchemaRegistryURL) == "" {
		*errorMessage = "schema registry URL is not configured"
		return false
	}
	return true
}

func (s Server) requireKSQLDB(ctx context.Context, errorMessage *string) bool {
	if s.ksql == nil {
		*errorMessage = "ksqlDB service is not configured"
		return false
	}
	if strings.TrimSpace(s.activeCluster(ctx).KSQLDBURL) == "" {
		*errorMessage = "ksqlDB URL is not configured"
		return false
	}
	return true
}
