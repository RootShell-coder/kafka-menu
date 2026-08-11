package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestAuditEventsFiltersAndPaginates(t *testing.T) {
	store := &fakeAuditStore{events: []storage.AuditEvent{
		{ID: 3, Timestamp: time.Now(), PrincipalUsername: "alice", ClusterID: "local", Operation: "topic.create", Success: true},
		{ID: 2, Timestamp: time.Now(), PrincipalUsername: "bob", ClusterID: "local", Operation: "topic.delete", Success: false},
	}}
	mux := http.NewServeMux()
	New(Options{Audit: store}).Register(mux)

	first := httptest.NewRecorder()
	target := "/api/v1/audit?page_size=1&sort=updated&order=desc&principal=alice&cluster=local&operation=topic&result=success&from=2026-01-01T00%3A00%3A00Z"
	mux.ServeHTTP(first, httptest.NewRequest(http.MethodGet, target, nil))
	if first.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", first.Code, first.Body.String())
	}
	var page AuditListResponse
	if err := json.Unmarshal(first.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Events) != 1 || page.NextPageToken == "" || store.lastPage.Principal != "alice" || store.lastPage.Result != "success" || store.lastPage.From.IsZero() {
		t.Fatalf("unexpected page=%#v request=%#v", page, store.lastPage)
	}

	second := httptest.NewRecorder()
	mux.ServeHTTP(second, httptest.NewRequest(http.MethodGet, target+"&page_token="+url.QueryEscape(page.NextPageToken), nil))
	if second.Code != http.StatusOK || store.lastPage.CursorID != 3 {
		t.Fatalf("cursor status=%d request=%#v body=%s", second.Code, store.lastPage, second.Body.String())
	}
}

func TestAuditEventsRejectsCursorWithChangedFilters(t *testing.T) {
	cursor := encodeAuditCursor(auditCursor{Version: 1, ID: 10, Principal: "alice"})
	mux := http.NewServeMux()
	New(Options{Audit: &fakeAuditStore{}}).Register(mux)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/audit?principal=bob&page_token="+url.QueryEscape(cursor), nil))
	if response.Code != http.StatusBadRequest {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
}

func TestAuditEventsRejectsInvalidTimeAndSort(t *testing.T) {
	for _, target := range []string{"/api/v1/audit?from=yesterday", "/api/v1/audit?result=maybe", "/api/v1/audit?sort=principal", "/api/v1/audit?order=sideways"} {
		mux := http.NewServeMux()
		New(Options{Audit: &fakeAuditStore{}}).Register(mux)
		response := httptest.NewRecorder()
		mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, target, nil))
		if response.Code != http.StatusBadRequest {
			t.Fatalf("%s status=%d body=%s", target, response.Code, response.Body.String())
		}
	}
}
