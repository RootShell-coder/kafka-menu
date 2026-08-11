package schemaregistry

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestServiceListsReferencedBySchemaIDs(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/subjects/common-value/versions/2/referencedby" {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte(`[42,7]`))
	}))
	defer server.Close()

	ids, err := NewService().ListReferencedBy(context.Background(), Config{URL: server.URL}, "common-value", 2)
	if err != nil {
		t.Fatalf("list referenced by: %v", err)
	}
	if len(ids) != 2 || ids[0] != 7 || ids[1] != 42 {
		t.Fatalf("unexpected IDs: %#v", ids)
	}
}

func TestServiceBoundsReferencedBySchemaIDs(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31,32]`))
	}))
	defer server.Close()

	if _, err := NewService().ListReferencedBy(context.Background(), Config{URL: server.URL}, "common-value", 2); err == nil {
		t.Fatal("expected bounded reference error")
	}
}
