package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
)

type fakeMessageSchemaReader struct {
	*fakeSchemaRegistryReader
	schemaCalls  int
	versionCalls int
}

type failingMessageSchemaReader struct{ *fakeSchemaRegistryReader }

func (f *failingMessageSchemaReader) GetSchemaByID(context.Context, schemaregistry.Config, int) (schemaregistry.Schema, error) {
	return schemaregistry.Schema{}, errors.New("schema registry offline")
}

func (f *failingMessageSchemaReader) ListSchemaVersionsByID(context.Context, schemaregistry.Config, int) ([]schemaregistry.SchemaVersion, error) {
	return nil, errors.New("schema versions offline")
}

type mixedMessageSchemaReader struct{ *fakeSchemaRegistryReader }

func (f *mixedMessageSchemaReader) GetSchemaByID(_ context.Context, _ schemaregistry.Config, id int) (schemaregistry.Schema, error) {
	if id == 42 {
		return schemaregistry.Schema{ID: id, SchemaType: "JSON", Schema: `{}`}, nil
	}
	return schemaregistry.Schema{ID: id, SchemaType: "AVRO", Schema: `{"type":"string"}`}, nil
}

func (f *mixedMessageSchemaReader) ListSchemaVersionsByID(_ context.Context, _ schemaregistry.Config, id int) ([]schemaregistry.SchemaVersion, error) {
	return []schemaregistry.SchemaVersion{{Subject: "subject", Version: id}}, nil
}

func (f *fakeMessageSchemaReader) GetSchemaByID(context.Context, schemaregistry.Config, int) (schemaregistry.Schema, error) {
	f.schemaCalls++
	return schemaregistry.Schema{ID: 42, SchemaType: "JSON"}, nil
}

func (f *fakeMessageSchemaReader) ListSchemaVersionsByID(context.Context, schemaregistry.Config, int) ([]schemaregistry.SchemaVersion, error) {
	f.versionCalls++
	return []schemaregistry.SchemaVersion{{Subject: "orders-value", Version: 3}}, nil
}

func TestMessagesEndpointEnrichesAndCachesSchemaMetadata(t *testing.T) {
	mux := http.NewServeMux()
	schema := &fakeMessageSchemaReader{fakeSchemaRegistryReader: &fakeSchemaRegistryReader{}}
	fakeKafka := &fakeKafkaMetadataReader{messages: []kafka.MessageRecord{
		{Topic: "orders", Value: append([]byte{0, 0, 0, 0, 42}, []byte(`{"id":1}`)...), ValuePresent: true},
		{Topic: "orders", Key: append([]byte{0, 0, 0, 0, 42}, []byte(`{"id":2}`)...), KeyPresent: true},
	}}
	New(Options{Kafka: fakeKafka, SchemaRegistry: schema, SchemaRegistryURL: "http://schema-registry:8081"}).Register(mux)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/messages?topic=orders", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("status=%d: %s", response.Code, response.Body.String())
	}
	var body MessagesResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	value := body.Messages[0]
	if value.ValueSchemaType != "JSON" || len(value.ValueSchemaVersions) != 1 || value.ValueSchemaVersions[0].Version != 3 {
		t.Fatalf("unexpected schema metadata: %#v", value)
	}
	if value.ValueText != `{"id":1}` || value.ValueDecodeError != "" {
		t.Fatalf("unexpected decoded JSON Schema value: text=%q error=%q", value.ValueText, value.ValueDecodeError)
	}
	if schema.schemaCalls != 1 || schema.versionCalls != 1 {
		t.Fatalf("schema metadata was not cached: schema=%d versions=%d", schema.schemaCalls, schema.versionCalls)
	}
}

func TestDecodeConfluentJSONSchemaKeepsErrorsLocal(t *testing.T) {
	schema := schemaregistry.Schema{SchemaType: "JSON"}
	encoded := "AAAAACp7aW52YWxpZA=="
	decoded, errText := decodeConfluentPayload(context.Background(), encoded, false, schema, nil)
	if decoded != "" || errText != "JSON Schema payload is not valid JSON" {
		t.Fatalf("decoded=%q error=%q", decoded, errText)
	}
	decoded, errText = decodeConfluentPayload(context.Background(), encoded, true, schema, nil)
	if decoded != "" || errText == "" {
		t.Fatalf("truncated decoded=%q error=%q", decoded, errText)
	}
}

func TestMessagesEndpointKeepsOriginalBytesDuringSchemaRegistryOutage(t *testing.T) {
	original := append([]byte{0, 0, 0, 0, 42}, []byte(`{"id":1}`)...)
	mux := http.NewServeMux()
	reader := &failingMessageSchemaReader{fakeSchemaRegistryReader: &fakeSchemaRegistryReader{}}
	New(Options{Kafka: &fakeKafkaMetadataReader{messages: []kafka.MessageRecord{{Topic: "orders", Value: original, ValuePresent: true}}}, SchemaRegistry: reader, SchemaRegistryURL: "http://schema-registry:8081"}).Register(mux)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/messages?topic=orders", nil))
	var body MessagesResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil || len(body.Messages) != 1 {
		t.Fatalf("decode response: %v body=%s", err, response.Body.String())
	}
	row := body.Messages[0]
	if row.ValueBase64 == "" || row.ValueSchemaLookupError == "" || row.ValueText != "" {
		t.Fatalf("schema outage did not preserve original bytes and local error: %#v", row)
	}
}

func TestMessagesEndpointHandlesMixedSchemaTypesIndependently(t *testing.T) {
	mux := http.NewServeMux()
	reader := &mixedMessageSchemaReader{fakeSchemaRegistryReader: &fakeSchemaRegistryReader{}}
	messages := []kafka.MessageRecord{
		{Topic: "mixed", Value: append([]byte{0, 0, 0, 0, 42}, []byte(`{"id":1}`)...), ValuePresent: true},
		{Topic: "mixed", Value: []byte{0, 0, 0, 0, 43, 6, 'a', 'b', 'c'}, ValuePresent: true},
	}
	New(Options{Kafka: &fakeKafkaMetadataReader{messages: messages}, SchemaRegistry: reader, SchemaRegistryURL: "http://schema-registry:8081"}).Register(mux)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/messages?topic=mixed", nil))
	var body MessagesResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil || len(body.Messages) != 2 {
		t.Fatalf("decode response: %v body=%s", err, response.Body.String())
	}
	if body.Messages[0].ValueSchemaType != "JSON" || body.Messages[0].ValueDecodeError != "" || body.Messages[1].ValueSchemaType != "AVRO" || body.Messages[1].ValueDecodeError != "" {
		t.Fatalf("mixed schema rows interfered with each other: %#v", body.Messages)
	}
}
