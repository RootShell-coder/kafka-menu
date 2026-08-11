package schemaregistry

import (
	"context"
	"testing"
)

func TestValidateSchemaFormats(t *testing.T) {
	tests := []struct{ kind, source string }{
		{"AVRO", `{"type":"record","name":"Order","fields":[{"name":"id","type":"long"}]}`},
		{"JSON", `{"type":"object","properties":{"id":{"type":"integer"}}}`},
		{"PROTOBUF", `syntax = "proto3"; message Order { int64 id = 1; }`},
	}
	for _, test := range tests {
		if got := ValidateSchema(context.Background(), test.kind, test.source, nil); len(got) != 0 {
			t.Fatalf("%s diagnostics: %#v", test.kind, got)
		}
	}
}

func TestValidateSchemaReportsInvalidSource(t *testing.T) {
	if got := ValidateSchema(context.Background(), "JSON", `{`, nil); len(got) != 1 || got[0].Severity != "error" {
		t.Fatalf("unexpected diagnostics: %#v", got)
	}
}
