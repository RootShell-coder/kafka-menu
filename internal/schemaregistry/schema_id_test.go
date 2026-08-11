package schemaregistry

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestServiceReadsSchemaAndSubjectVersionsByID(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/schemas/ids/42":
			_, _ = w.Write([]byte(`{"schemaType":"JSON","schema":"{}"}`))
		case "/schemas/ids/42/versions":
			_, _ = w.Write([]byte(`[{"subject":"orders-value","version":3},{"subject":"archive-value","version":1}]`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	service := NewService()
	cfg := Config{URL: server.URL, Timeout: time.Second}
	schema, err := service.GetSchemaByID(context.Background(), cfg, 42)
	if err != nil {
		t.Fatalf("get schema by ID: %v", err)
	}
	versions, err := service.ListSchemaVersionsByID(context.Background(), cfg, 42)
	if err != nil {
		t.Fatalf("list versions by ID: %v", err)
	}
	if schema.ID != 42 || schema.SchemaType != "JSON" || len(versions) != 2 {
		t.Fatalf("unexpected metadata: schema=%#v versions=%#v", schema, versions)
	}
	if versions[0].Subject != "archive-value" || versions[1].Version != 3 {
		t.Fatalf("versions are not sorted: %#v", versions)
	}
}

func TestServiceGetSchemaByIDDefaultsToAvro(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"schema":"{}"}`))
	}))
	defer server.Close()
	schema, err := NewService().GetSchemaByID(context.Background(), Config{URL: server.URL}, 0)
	if err != nil || schema.SchemaType != "AVRO" {
		t.Fatalf("schema=%#v err=%v", schema, err)
	}
}
