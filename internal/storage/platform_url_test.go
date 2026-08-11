package storage

import (
	"strings"
	"testing"
	"time"
)

func TestValidatePlatformEndpointRejectsURLCredentials(t *testing.T) {
	endpoint := PlatformEndpoint{ID: "schema", ClusterID: "local", Kind: PlatformSchemaRegistry, Name: "Schema", URL: "https://user:password@schema.example", RequestTimeout: time.Second, RowLimit: 100, ByteLimit: 1 << 20}
	if err := validatePlatformEndpoint(endpoint); err == nil || !strings.Contains(err.Error(), "must not contain credentials") {
		t.Fatalf("credential URL error = %v", err)
	}
	endpoint.Kind = PlatformKSQLDB
	endpoint.URL = "https://user:password@ksql.example"
	if err := validatePlatformEndpoint(endpoint); err == nil || !strings.Contains(err.Error(), "must not contain credentials") {
		t.Fatalf("credential URL error = %v", err)
	}
}

func TestValidateClusterRequiresKafkaVersion(t *testing.T) {
	for _, version := range []string{"", "auto", "DEFAULT"} {
		cluster := Cluster{ID: "local", Name: "Local", BootstrapServers: "localhost:9092", KafkaVersion: version}
		if err := validateCluster(cluster); err == nil || !strings.Contains(err.Error(), "Kafka version is required") {
			t.Fatalf("version %q error = %v", version, err)
		}
	}
}

func TestSanitizePlatformURLRemovesUserinfo(t *testing.T) {
	if got := SanitizePlatformURL("https://user:password@example.test/path"); got != "https://example.test/path" {
		t.Fatalf("sanitized URL = %q", got)
	}
}
