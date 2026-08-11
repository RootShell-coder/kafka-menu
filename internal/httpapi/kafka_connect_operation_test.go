package httpapi

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestExistingStaleConnectOperationBecomesOutcomeUnknown(t *testing.T) {
	t.Parallel()
	store := &connectOperationStore{records: map[string]storage.OperationRecord{
		"operation": {
			ID: "connect-operation", Status: storage.OperationRunning,
			UpdatedAt: time.Now().Add(-time.Minute), ResultJSON: `{}`,
		},
	}}
	server := Server{operations: store, requestLimit: time.Second}
	response := httptest.NewRecorder()
	server.writeExistingConnectOperation(response, httptest.NewRequest("POST", "/", nil), store.records["operation"])

	if response.Code != 409 || !strings.Contains(response.Body.String(), "operator reconciliation") {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	store.mu.Lock()
	record := store.records["operation"]
	store.mu.Unlock()
	if record.Status != storage.OperationOutcomeUnknown {
		t.Fatalf("status=%s, want %s", record.Status, storage.OperationOutcomeUnknown)
	}
}
