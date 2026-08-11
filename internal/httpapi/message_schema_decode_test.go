package httpapi

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
)

func TestDecodeConfluentAvroPayload(t *testing.T) {
	schema := schemaregistry.Schema{
		SchemaType: "AVRO",
		Schema:     `{"type":"record","name":"Order","fields":[{"name":"id","type":"long"},{"name":"name","type":"string"}]}`,
	}
	source := append([]byte{0, 0, 0, 0, 42}, []byte{2, 2, 'A'}...)
	decoded, errText := decodeConfluentPayload(context.Background(), base64.StdEncoding.EncodeToString(source), false, schema, nil)
	if errText != "" || !sameJSON(decoded, `{"id":1,"name":"A"}`) {
		t.Fatalf("decoded=%q error=%q", decoded, errText)
	}
}

func sameJSON(left, right string) bool {
	var leftValue, rightValue any
	if json.Unmarshal([]byte(left), &leftValue) != nil || json.Unmarshal([]byte(right), &rightValue) != nil {
		return false
	}
	return reflect.DeepEqual(leftValue, rightValue)
}

func TestDecodeConfluentAvroPayloadReportsInvalidData(t *testing.T) {
	schema := schemaregistry.Schema{SchemaType: "AVRO", Schema: `"long"`}
	source := []byte{0, 0, 0, 0, 42}
	decoded, errText := decodeConfluentPayload(context.Background(), base64.StdEncoding.EncodeToString(source), false, schema, nil)
	if decoded != "" || !strings.Contains(errText, "decode Avro payload") {
		t.Fatalf("decoded=%q error=%q", decoded, errText)
	}
}

func TestDecodeConfluentPayloadEnforcesAutomaticLimit(t *testing.T) {
	schema := schemaregistry.Schema{SchemaType: "JSON", Schema: `{}`}
	source := append([]byte{0, 0, 0, 0, 42}, make([]byte, maxAutomaticSchemaDecodeBytes+1)...)
	decoded, errText := decodeConfluentPayload(context.Background(), base64.StdEncoding.EncodeToString(source), false, schema, nil)
	if decoded != "" || !strings.Contains(errText, "limited") {
		t.Fatalf("decoded=%q error=%q", decoded, errText)
	}
}

func TestDecodeConfluentProtobufPayload(t *testing.T) {
	schema := schemaregistry.Schema{SchemaType: "PROTOBUF", Schema: `syntax = "proto3"; message Order { int64 id = 1; string name = 2; }`}
	protobufPayload := []byte{0, 0x08, 0x01, 0x12, 0x01, 'A'}
	source := append([]byte{0, 0, 0, 0, 42}, protobufPayload...)
	decoded, errText := decodeConfluentPayload(context.Background(), base64.StdEncoding.EncodeToString(source), false, schema, nil)
	if errText != "" || decoded != `{"id":"1","name":"A"}` {
		t.Fatalf("decoded=%q error=%q", decoded, errText)
	}
}

func TestDecodeConfluentProtobufPayloadResolvesReferences(t *testing.T) {
	schema := schemaregistry.Schema{SchemaType: "PROTOBUF", Schema: `syntax = "proto3"; import "common.proto"; message Order { Common common = 1; }`}
	references := map[string]string{"common.proto": `syntax = "proto3"; message Common { string name = 1; }`}
	protobufPayload := []byte{0, 0x0a, 0x03, 0x0a, 0x01, 'A'}
	source := append([]byte{0, 0, 0, 0, 42}, protobufPayload...)
	decoded, errText := decodeConfluentPayload(context.Background(), base64.StdEncoding.EncodeToString(source), false, schema, references)
	if errText != "" || decoded != `{"common":{"name":"A"}}` {
		t.Fatalf("decoded=%q error=%q", decoded, errText)
	}
}

func TestReadConfluentMessageIndexes(t *testing.T) {
	indexes, payload, err := readConfluentMessageIndexes([]byte{4, 0, 2, 0xaa})
	if err != nil || len(indexes) != 2 || indexes[0] != 0 || indexes[1] != 1 || len(payload) != 1 || payload[0] != 0xaa {
		t.Fatalf("indexes=%v payload=%x error=%v", indexes, payload, err)
	}
}
