package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

func TestSettingsEndpointReturnsRuntimeSettings(t *testing.T) {
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{}
	New(Options{
		Version: "test-version",
		Kafka:   fakeKafka,
		Cluster: kafka.ClusterConfig{
			ID:               "local",
			Name:             "Local Kafka",
			BootstrapServers: []string{"kafka-1:9092", "kafka-2:9092"},
			ReadOnly:         true,
		},
		SchemaRegistryURL: "http://user:password@schema-registry:8081/path?token=secret",
		KSQLDBURL:         "http://ksqldb:8088",
		RequestLimit:      12 * time.Second,
	}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/settings", nil))

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusOK)
	}
	var body SettingsResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Total == 0 || len(body.Sections) != 3 {
		t.Fatalf("unexpected settings response: %#v", body)
	}
	if settingValue(body, "Runtime", "Service version") != "test-version" {
		t.Fatalf("service version = %q, want test-version", settingValue(body, "Runtime", "Service version"))
	}
	if settingValue(body, "Access", "Write access") != "denied" {
		t.Fatalf("write access = %q, want denied", settingValue(body, "Access", "Write access"))
	}
	if settingValue(body, "Platform", "Schema Registry") != "configured" {
		t.Fatalf("schema registry = %q, want configured", settingValue(body, "Platform", "Schema Registry"))
	}
	if settingDetail(body, "Platform", "Schema Registry") != "http://schema-registry:8081/path" {
		t.Fatalf("schema registry detail = %q, want sanitized URL", settingDetail(body, "Platform", "Schema Registry"))
	}
	if fakeKafka.testConnectionCalls != 0 {
		t.Fatalf("TestConnection calls = %d, want 0", fakeKafka.testConnectionCalls)
	}
}

func settingValue(response SettingsResponse, sectionName string, key string) string {
	row, ok := findSetting(response, sectionName, key)
	if !ok {
		return ""
	}
	return row.Value
}

func settingDetail(response SettingsResponse, sectionName string, key string) string {
	row, ok := findSetting(response, sectionName, key)
	if !ok {
		return ""
	}
	return row.Detail
}

func findSetting(response SettingsResponse, sectionName string, key string) (SettingRow, bool) {
	for _, section := range response.Sections {
		if section.Name != sectionName {
			continue
		}
		for _, row := range section.Rows {
			if row.Key == key {
				return row, true
			}
		}
	}
	return SettingRow{}, false
}
