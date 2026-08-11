package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

func TestMessagesEndpointFiltersOnlyBoundedWindow(t *testing.T) {
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{messages: []kafka.MessageRecord{
		{Topic: "orders", Offset: 1, Key: []byte("customer-42"), KeyPresent: true, Value: []byte(`{"customer":{"tier":"gold"}}`), ValuePresent: true, Headers: []kafka.MessageHeader{{Key: "trace", Value: []byte("west-1"), ValuePresent: true}}},
		{Topic: "orders", Offset: 2, Key: []byte("customer-7"), KeyPresent: true, Value: []byte(`{"customer":{"tier":"silver"}}`), ValuePresent: true, Headers: []kafka.MessageHeader{{Key: "trace", Value: []byte("east-1"), ValuePresent: true}}},
	}}
	New(Options{Kafka: fakeKafka}).Register(mux)
	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/api/v1/messages?topic=orders&limit=2&filter_key=42&filter_header=trace&filter_header_value=west&filter_json_field=value&filter_json_path=customer.tier&filter_json_value=gold", nil)
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("status=%d: %s", response.Code, response.Body.String())
	}
	var body MessagesResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if len(body.Messages) != 1 || body.Messages[0].Offset != 1 || fakeKafka.lastReadRequest.Limit != 2 {
		t.Fatalf("unexpected bounded filtered response: %#v request=%#v", body.Messages, fakeKafka.lastReadRequest)
	}
}

func TestMessagesEndpointRejectsUnboundedJSONPath(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{Kafka: &fakeKafkaMetadataReader{}}).Register(mux)
	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/api/v1/messages?topic=orders&filter_json_path=a.b.c.d.e.f.g.h.i.j.k.l.m.n.o.p.q", nil)
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("status=%d: %s", response.Code, response.Body.String())
	}
}
