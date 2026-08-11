package schemaregistry

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestServiceListSubjects(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/subjects" {
			t.Fatalf("unexpected path: %s", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`["orders-value","payments-key"]`))
	}))
	defer server.Close()

	subjects, err := NewService().ListSubjects(context.Background(), Config{
		URL:     server.URL + "/",
		Timeout: time.Second,
	})
	if err != nil {
		t.Fatalf("list subjects: %v", err)
	}
	if len(subjects) != 2 || subjects[0].Name != "orders-value" || subjects[1].Name != "payments-key" {
		t.Fatalf("unexpected subjects: %#v", subjects)
	}
}

func TestServiceListSubjectVersions(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.EscapedPath() != "/subjects/orders%2Fvalue/versions" {
			t.Fatalf("unexpected path: %s", r.URL.EscapedPath())
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[3,1,2]`))
	}))
	defer server.Close()

	versions, err := NewService().ListSubjectVersions(context.Background(), Config{
		URL:     server.URL,
		Timeout: time.Second,
	}, "orders/value")
	if err != nil {
		t.Fatalf("list subject versions: %v", err)
	}
	if len(versions) != 3 || versions[0] != 1 || versions[2] != 3 {
		t.Fatalf("unexpected versions: %#v", versions)
	}
}

func TestServiceGetSchemaDefaultsAvroType(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.EscapedPath() != "/subjects/orders-value/versions/2" {
			t.Fatalf("unexpected path: %s", r.URL.EscapedPath())
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"subject":"orders-value","version":2,"id":7,"schema":"{\"type\":\"record\"}"}`))
	}))
	defer server.Close()

	schema, err := NewService().GetSchema(context.Background(), Config{
		URL:     server.URL,
		Timeout: time.Second,
	}, "orders-value", 2)
	if err != nil {
		t.Fatalf("get schema: %v", err)
	}
	if schema.ID != 7 || schema.Version != 2 || schema.SchemaType != "AVRO" {
		t.Fatalf("unexpected schema: %#v", schema)
	}
}

func TestServiceGetCompatibility(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.EscapedPath() {
		case "/config":
			_, _ = w.Write([]byte(`{"compatibilityLevel":"BACKWARD"}`))
		case "/config/orders-value":
			_, _ = w.Write([]byte(`{"compatibilityLevel":"FULL_TRANSITIVE"}`))
		case "/config/inherited-value":
			w.WriteHeader(http.StatusNotFound)
		default:
			t.Fatalf("unexpected path: %s", r.URL.EscapedPath())
		}
	}))
	defer server.Close()

	service := NewService()
	global, err := service.GetGlobalCompatibility(context.Background(), Config{URL: server.URL, Timeout: time.Second})
	if err != nil {
		t.Fatalf("get global compatibility: %v", err)
	}
	subject, err := service.GetSubjectCompatibility(context.Background(), Config{URL: server.URL, Timeout: time.Second}, "orders-value")
	if err != nil {
		t.Fatalf("get subject compatibility: %v", err)
	}
	inherited, err := service.GetSubjectCompatibility(context.Background(), Config{URL: server.URL, Timeout: time.Second}, "inherited-value")
	if err != nil {
		t.Fatalf("get inherited compatibility: %v", err)
	}
	if global.Level != "BACKWARD" || subject.Level != "FULL_TRANSITIVE" || subject.Inherited || inherited.Level != "BACKWARD" || !inherited.Inherited {
		t.Fatalf("unexpected compatibility: global=%#v subject=%#v", global, subject)
	}
}

func TestServiceDeleteSubjectCompatibility(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete || r.URL.EscapedPath() != "/config/orders-value" {
			t.Fatalf("unexpected request: %s %s", r.Method, r.URL.EscapedPath())
		}
		_, _ = w.Write([]byte(`{"compatibilityLevel":"BACKWARD"}`))
	}))
	defer server.Close()

	result, err := NewService().DeleteSubjectCompatibility(context.Background(), Config{URL: server.URL, Timeout: time.Second}, "orders-value")
	if err != nil || result.Level != "BACKWARD" || !result.Inherited {
		t.Fatalf("delete subject compatibility: result=%#v err=%v", result, err)
	}
}

func TestServiceRegisterSchema(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Fatalf("unexpected method: %s", r.Method)
		}
		if r.URL.EscapedPath() != "/subjects/orders-value/versions" {
			t.Fatalf("unexpected path: %s", r.URL.EscapedPath())
		}
		var payload map[string]string
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		if payload["schemaType"] != "JSON" || payload["schema"] != `{"type":"object"}` {
			t.Fatalf("unexpected payload: %#v", payload)
		}
		_, _ = w.Write([]byte(`{"id":42}`))
	}))
	defer server.Close()

	result, err := NewService().RegisterSchema(context.Background(), Config{URL: server.URL, Timeout: time.Second}, RegisterSchemaRequest{
		Subject:    "orders-value",
		SchemaType: "json",
		Schema:     `{"type":"object"}`,
	})
	if err != nil {
		t.Fatalf("register schema: %v", err)
	}
	if result.ID != 42 {
		t.Fatalf("unexpected result: %#v", result)
	}
}

func TestServiceChecksCompatibilityWithReferences(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/compatibility/subjects/orders-value/versions/latest" || r.URL.Query().Get("verbose") != "true" {
			t.Fatalf("unexpected request URL: %s", r.URL.String())
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatalf("decode body: %v", err)
		}
		if references, ok := body["references"].([]any); !ok || len(references) != 1 {
			t.Fatalf("references missing: %#v", body)
		}
		_, _ = w.Write([]byte(`{"is_compatible":false,"messages":["field id was removed"]}`))
	}))
	defer server.Close()

	result, err := NewService().CheckCompatibility(context.Background(), Config{URL: server.URL}, RegisterSchemaRequest{
		Subject: "orders-value", SchemaType: "AVRO", Schema: `{}`,
		References: []SchemaReference{{Name: "common.avsc", Subject: "common-value", Version: 1}},
	})
	if err != nil || result.Compatible || len(result.Messages) != 1 {
		t.Fatalf("result=%#v err=%v", result, err)
	}
}

func TestServiceUpdateCompatibility(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			t.Fatalf("unexpected method: %s", r.Method)
		}
		if r.URL.EscapedPath() != "/config/orders-value" {
			t.Fatalf("unexpected path: %s", r.URL.EscapedPath())
		}
		var payload map[string]string
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		if payload["compatibility"] != "FULL_TRANSITIVE" {
			t.Fatalf("unexpected payload: %#v", payload)
		}
		_, _ = w.Write([]byte(`{"compatibility":"FULL_TRANSITIVE"}`))
	}))
	defer server.Close()

	compatibility, err := NewService().UpdateCompatibility(context.Background(), Config{URL: server.URL, Timeout: time.Second}, UpdateCompatibilityRequest{
		Subject: "orders-value",
		Level:   "full_transitive",
	})
	if err != nil {
		t.Fatalf("update compatibility: %v", err)
	}
	if compatibility.Level != "FULL_TRANSITIVE" {
		t.Fatalf("unexpected compatibility: %#v", compatibility)
	}
}

func TestServiceDeleteSubject(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete {
			t.Fatalf("unexpected method: %s", r.Method)
		}
		if r.URL.EscapedPath() != "/subjects/orders-value" {
			t.Fatalf("unexpected path: %s", r.URL.EscapedPath())
		}
		if r.URL.Query().Get("permanent") != "true" {
			t.Fatalf("unexpected query: %s", r.URL.RawQuery)
		}
		_, _ = w.Write([]byte(`[3,1,2]`))
	}))
	defer server.Close()

	versions, err := NewService().DeleteSubject(context.Background(), Config{URL: server.URL, Timeout: time.Second}, DeleteSubjectRequest{
		Subject:   "orders-value",
		Permanent: true,
	})
	if err != nil {
		t.Fatalf("delete subject: %v", err)
	}
	if len(versions) != 3 || versions[0] != 1 || versions[2] != 3 {
		t.Fatalf("unexpected versions: %#v", versions)
	}
}

func TestServiceDeleteSubjectVersion(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete {
			t.Fatalf("unexpected method: %s", r.Method)
		}
		if r.URL.EscapedPath() != "/subjects/orders-value/versions/2" {
			t.Fatalf("unexpected path: %s", r.URL.EscapedPath())
		}
		if r.URL.Query().Get("permanent") != "false" {
			t.Fatalf("unexpected query: %s", r.URL.RawQuery)
		}
		_, _ = w.Write([]byte(`2`))
	}))
	defer server.Close()

	version, err := NewService().DeleteSubjectVersion(context.Background(), Config{URL: server.URL, Timeout: time.Second}, DeleteSubjectVersionRequest{
		Subject: "orders-value",
		Version: 2,
	})
	if err != nil {
		t.Fatalf("delete subject version: %v", err)
	}
	if version != 2 {
		t.Fatalf("unexpected version: %d", version)
	}
}

func TestServiceListSubjectsRejectsInvalidURL(t *testing.T) {
	_, err := NewService().ListSubjects(context.Background(), Config{URL: "localhost:8081"})
	if err == nil {
		t.Fatal("expected invalid URL error")
	}
}

func TestDecodeLimitedJSONRejectsOversizedResponse(t *testing.T) {
	var target map[string]string
	err := decodeLimitedJSON(strings.NewReader(`{"value":"large"}`), &target, 8)
	if err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("oversized response error = %v", err)
	}
}

func TestServiceRejectsCredentialsInURL(t *testing.T) {
	_, err := NewService().ListSubjects(context.Background(), Config{URL: "https://user:password@example.test"})
	if err == nil || !strings.Contains(err.Error(), "must not contain credentials") {
		t.Fatalf("credential URL error = %v", err)
	}
}
