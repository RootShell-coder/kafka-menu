package schemaregistry

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestListSubjectsUsesBearerAuthentication(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer registry-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`["orders-value"]`))
	}))
	defer server.Close()

	subjects, err := NewService().ListSubjects(context.Background(), Config{URL: server.URL, AuthType: "bearer", BearerToken: "registry-token"})
	if err != nil || len(subjects) != 1 {
		t.Fatalf("authenticated subjects=%#v err=%v", subjects, err)
	}
}
