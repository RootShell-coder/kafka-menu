package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
)

func TestMessagesEndpointDecodesSelectedRawAvroSchema(t *testing.T) {
	mux := http.NewServeMux()
	schema := &fakeSchemaRegistryReader{schema: schemaregistry.Schema{
		Subject: "orders-value", Version: 2, ID: 7, SchemaType: "AVRO",
		Schema: `{"type":"record","name":"Order","fields":[{"name":"id","type":"long"},{"name":"name","type":"string"}]}`,
	}}
	fakeKafka := &fakeKafkaMetadataReader{messages: []kafka.MessageRecord{{
		Topic: "orders", Value: []byte{2, 2, 'A'}, ValuePresent: true,
	}}}
	New(Options{Kafka: fakeKafka, SchemaRegistry: schema, SchemaRegistryURL: "http://schema-registry:8081"}).Register(mux)
	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/api/v1/messages?topic=orders&raw_avro_topic_pattern=%5Eorders%24&raw_value_subject=orders-value&raw_value_version=2", nil)
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("status=%d: %s", response.Code, response.Body.String())
	}
	var body MessagesResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	message := body.Messages[0]
	if !sameJSON(message.ValueText, `{"id":1,"name":"A"}`) || message.ValueEncodingHint != "raw-avro" || message.ValueSchemaID == nil || *message.ValueSchemaID != 7 {
		t.Fatalf("unexpected raw Avro message: %#v", message)
	}
}

func TestMessagesEndpointRejectsIncompleteRawAvroSelection(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{Kafka: &fakeKafkaMetadataReader{}}).Register(mux)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/messages?topic=orders&raw_value_subject=orders-value", nil))
	if response.Code != http.StatusBadRequest {
		t.Fatalf("status=%d: %s", response.Code, response.Body.String())
	}
}
