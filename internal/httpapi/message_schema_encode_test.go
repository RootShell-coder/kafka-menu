package httpapi

import (
	"context"
	"encoding/base64"
	"strings"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
)

func TestEncodeConfluentJSONSchemaRoundTrip(t *testing.T) {
	schema := schemaregistry.Schema{ID: 12, SchemaType: "JSON", Schema: `{"type":"object","required":["ok"],"properties":{"ok":{"type":"boolean"}}}`}
	encoded, err := encodeConfluentPayload(context.Background(), []byte(`{"ok":true}`), schema, nil)
	if err != nil {
		t.Fatalf("encode JSON Schema: %v", err)
	}
	decoded, decodeError := decodeConfluentPayload(context.Background(), base64.StdEncoding.EncodeToString(encoded), false, schema, nil)
	if decodeError != "" || decoded != `{"ok":true}` {
		t.Fatalf("decoded=%q error=%q", decoded, decodeError)
	}
}

func TestEncodeConfluentJSONSchemaRejectsInvalidInstance(t *testing.T) {
	schema := schemaregistry.Schema{ID: 12, SchemaType: "JSON", Schema: `{"type":"object","required":["ok"],"properties":{"ok":{"type":"boolean"}}}`}
	_, err := encodeConfluentPayload(context.Background(), []byte(`{"ok":"yes"}`), schema, nil)
	if err == nil || !strings.Contains(err.Error(), "validate JSON Schema payload") {
		t.Fatalf("error=%v", err)
	}
}

func TestEncodeConfluentJSONSchemaResolvesReferences(t *testing.T) {
	schema := schemaregistry.Schema{ID: 12, SchemaType: "JSON", Schema: `{"$ref":"common.json"}`}
	references := map[string]string{"common.json": `{"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}}`}
	if _, err := encodeConfluentPayload(context.Background(), []byte(`{"id":42}`), schema, references); err != nil {
		t.Fatalf("encode referenced JSON Schema: %v", err)
	}
}

func TestEncodeConfluentProtobufRoundTrip(t *testing.T) {
	schema := schemaregistry.Schema{ID: 17, SchemaType: "PROTOBUF", Schema: `syntax = "proto3"; message Event { string id = 1; int32 count = 2; }`}
	encoded, err := encodeConfluentPayload(context.Background(), []byte(`{"id":"abc","count":3}`), schema, nil)
	if err != nil {
		t.Fatalf("encode Protobuf: %v", err)
	}
	decoded, decodeError := decodeConfluentPayload(context.Background(), base64.StdEncoding.EncodeToString(encoded), false, schema, nil)
	if decodeError != "" || decoded != `{"id":"abc","count":3}` {
		t.Fatalf("decoded=%q error=%q", decoded, decodeError)
	}
}

func TestEncodeConfluentPayloadEnforcesSourceLimit(t *testing.T) {
	_, err := encodeConfluentPayload(context.Background(), []byte(strings.Repeat("x", maxAutomaticSchemaDecodeBytes+1)), schemaregistry.Schema{ID: 1, SchemaType: "JSON", Schema: `{}`}, nil)
	if err == nil || !strings.Contains(err.Error(), "limited") {
		t.Fatalf("error=%v", err)
	}
}
