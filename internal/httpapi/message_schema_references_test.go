package httpapi

import (
	"context"
	"strconv"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
)

type referenceGraphReader map[string]schemaregistry.Schema

func (r referenceGraphReader) GetSchema(_ context.Context, _ schemaregistry.Config, subject string, version int) (schemaregistry.Schema, error) {
	return r[schemaCacheKeyForTest(subject, version)], nil
}

func TestLoadMessageSchemaReferencesBoundsCycles(t *testing.T) {
	reader := referenceGraphReader{
		schemaCacheKeyForTest("a", 1): {Schema: `{"type":"string"}`, References: []schemaregistry.SchemaReference{{Name: "b.proto", Subject: "b", Version: 1}}},
		schemaCacheKeyForTest("b", 1): {Schema: `{"type":"string"}`, References: []schemaregistry.SchemaReference{{Name: "a.proto", Subject: "a", Version: 1}}},
	}
	sources, err := loadMessageSchemaReferences(context.Background(), reader, schemaregistry.Config{}, schemaregistry.Schema{
		References: []schemaregistry.SchemaReference{{Name: "a.proto", Subject: "a", Version: 1}},
	})
	if err != nil || len(sources) != 2 {
		t.Fatalf("cyclic references: sources=%#v err=%v", sources, err)
	}
}

func TestLoadMessageSchemaReferencesRejectsInvalidReference(t *testing.T) {
	_, err := loadMessageSchemaReferences(context.Background(), referenceGraphReader{}, schemaregistry.Config{}, schemaregistry.Schema{
		References: []schemaregistry.SchemaReference{{Name: "missing-version", Subject: "a"}},
	})
	if err == nil {
		t.Fatal("invalid schema reference was accepted")
	}
}

func schemaCacheKeyForTest(subject string, version int) string {
	return subject + "\x00" + strconv.Itoa(version)
}
