package httpapi

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
)

func TestProducePreviewEncodesAvroConfluentWirePayload(t *testing.T) {
	mux := http.NewServeMux()
	registry := &fakeSchemaRegistryReader{schema: schemaregistry.Schema{
		Subject: "orders-value", Version: 3, ID: 42, SchemaType: "AVRO",
		Schema: `{"type":"record","name":"Order","fields":[{"name":"name","type":"string"}]}`,
	}}
	New(Options{
		Kafka: registryKafkaReader(), SchemaRegistry: registry, SchemaRegistryURL: "http://registry:8081",
		Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}},
	}).Register(mux)
	body := `{"messages":[{"topic":"orders","value_base64":"eyJuYW1lIjoiQWRhIn0="}],"value_schema":{"subject":"orders-value","version":3}}`
	request := httptest.NewRequest(http.MethodPost, "/api/v1/messages/produce/preview", strings.NewReader(body))
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	var payload ProducePreviewResponse
	if err := json.Unmarshal(response.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if len(payload.Messages) != 1 || len(payload.Records) != 1 || payload.Records[0].ValueSchemaID == nil || *payload.Records[0].ValueSchemaID != 42 {
		t.Fatalf("unexpected preview: %#v", payload)
	}
	framed, err := base64.StdEncoding.DecodeString(payload.Messages[0].ValueBase64)
	if err != nil || len(framed) < 6 || framed[0] != 0 || binary.BigEndian.Uint32(framed[1:5]) != 42 {
		t.Fatalf("invalid wire payload %x err=%v", framed, err)
	}
	decoded, decodeError := decodeConfluentPayload(context.Background(), payload.Messages[0].ValueBase64, false, registry.schema, nil)
	if decodeError != "" || decoded != `{"name":"Ada"}` {
		t.Fatalf("decoded=%q error=%q", decoded, decodeError)
	}
}

func TestProducePreviewRejectsInvalidSchemaPayload(t *testing.T) {
	mux := http.NewServeMux()
	registry := &fakeSchemaRegistryReader{schema: schemaregistry.Schema{ID: 7, SchemaType: "JSON", Schema: `{"type":"object"}`}}
	New(Options{
		Kafka: registryKafkaReader(), SchemaRegistry: registry, SchemaRegistryURL: "http://registry:8081",
		Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}},
	}).Register(mux)
	request := httptest.NewRequest(http.MethodPost, "/api/v1/messages/produce/preview", strings.NewReader(`{"messages":[{"topic":"orders","value_base64":"bm90LWpzb24="}],"value_schema":{"subject":"orders-value","version":1}}`))
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), "not valid JSON") {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
}

func registryKafkaReader() *fakeKafkaMetadataReader { return &fakeKafkaMetadataReader{} }
