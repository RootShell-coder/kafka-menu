package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

func TestMessagesEndpointReportsEncodingAndConfluentSchemaID(t *testing.T) {
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{messages: []kafka.MessageRecord{
		{Topic: "orders", Partition: 0, Key: []byte(`{"id":1}`), KeyPresent: true, Value: []byte{0, 0, 0, 0, 42, 1, 2}, ValuePresent: true},
		{Topic: "orders", Partition: 0, Key: []byte{0xff}, KeyPresent: true, ValuePresent: false},
		{Topic: "orders", Partition: 0, ValuePresent: true},
	}}
	New(Options{Kafka: fakeKafka}).Register(mux)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/messages?topic=orders", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("status=%d: %s", response.Code, response.Body.String())
	}
	var body MessagesResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Messages[0].KeyEncodingHint != "json" || body.Messages[0].ValueEncodingHint != "confluent-wire" || body.Messages[0].ValueSchemaID == nil || *body.Messages[0].ValueSchemaID != 42 {
		t.Fatalf("unexpected schema metadata: %#v", body.Messages[0])
	}
	if body.Messages[1].KeyEncodingHint != "binary" || body.Messages[1].ValueEncodingHint != "null" || body.Messages[2].ValueEncodingHint != "empty" {
		t.Fatalf("unexpected encoding hints: %#v", body.Messages)
	}
}

func TestMessagePayloadMetadataDoesNotGuessFromTruncatedBytes(t *testing.T) {
	hint, schemaID := messagePayloadMetadata([]byte(`{"partial"`), true, true)
	if hint != "unknown (truncated)" || schemaID != nil {
		t.Fatalf("truncated metadata = %q, %#v", hint, schemaID)
	}
}
