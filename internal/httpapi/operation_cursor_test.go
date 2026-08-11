package httpapi

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestOperationCursorRoundTripAndRequestScope(t *testing.T) {
	record := storage.OperationRecord{ID: "op-2", UpdatedAt: time.Date(2026, 7, 12, 12, 0, 0, 0, time.UTC)}
	token := encodeOperationCursor(record, true)
	request := httptest.NewRequest(http.MethodGet, "/api/v1/operations?page_size=25&filter=offset&sort=updated&order=desc&page_token="+token, nil)
	response := httptest.NewRecorder()
	parsed, ok := parseOperationListRequest(response, request, "cluster-a", "oidc:test", "subject-1")
	if !ok || parsed.ClusterID != "cluster-a" || parsed.PrincipalSource != "oidc:test" || parsed.PrincipalID != "subject-1" || parsed.CursorID != "op-2" || !parsed.CursorUpdatedAt.Equal(record.UpdatedAt) || !parsed.Descending {
		t.Fatalf("parsed request=%#v ok=%v body=%s", parsed, ok, response.Body.String())
	}
}

func TestOperationCursorRejectsChangedSortOrder(t *testing.T) {
	token := encodeOperationCursor(storage.OperationRecord{ID: "op-2", UpdatedAt: time.Now().UTC()}, true)
	request := httptest.NewRequest(http.MethodGet, "/api/v1/operations?order=asc&page_token="+token, nil)
	response := httptest.NewRecorder()
	if _, ok := parseOperationListRequest(response, request, "local", "local-root", "root"); ok || response.Code != http.StatusBadRequest {
		t.Fatalf("cursor accepted with changed order: status=%d", response.Code)
	}
}
