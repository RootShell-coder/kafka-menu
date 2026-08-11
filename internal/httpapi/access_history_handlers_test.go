package httpapi

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestAccessRoleHistoryListAndRestoreCreatesNewVersion(t *testing.T) {
	store := &fakeAccessStore{
		roles: []storage.AccessRole{{
			ID: "reader", Name: "Current", Kind: "custom", DefinitionVersion: 2,
		}},
		roleVersions: []storage.AccessRoleVersion{{
			RoleID: "reader", Version: 1, Name: "Original", RecordedAt: "2026-07-16T00:00:00Z",
			Permissions: []storage.AccessPermission{{Resource: "TOPIC", Action: "READ"}},
		}},
	}
	mux := http.NewServeMux()
	New(Options{Access: store}).Register(mux)

	listRequest := httptest.NewRequest(http.MethodGet, "/api/v1/access/roles/reader/versions", nil)
	listResponse := httptest.NewRecorder()
	mux.ServeHTTP(listResponse, listRequest)
	if listResponse.Code != http.StatusOK {
		t.Fatalf("list status=%d body=%s", listResponse.Code, listResponse.Body.String())
	}
	var list accessRoleVersionsResponse
	if err := json.Unmarshal(listResponse.Body.Bytes(), &list); err != nil {
		t.Fatal(err)
	}
	if list.Total != 1 || list.Versions[0].Name != "Original" {
		t.Fatalf("history = %#v", list)
	}

	confirmation := "RESTORE ROLE reader VERSION 1"
	body, _ := json.Marshal(accessVersionRestoreRequest{Confirmation: confirmation})
	restoreRequest := httptest.NewRequest(http.MethodPost, "/api/v1/access/roles/reader/versions/1/restore", bytes.NewReader(body))
	addCSRF(t, mux, restoreRequest)
	restoreResponse := httptest.NewRecorder()
	mux.ServeHTTP(restoreResponse, restoreRequest)
	if restoreResponse.Code != http.StatusOK {
		t.Fatalf("restore status=%d body=%s", restoreResponse.Code, restoreResponse.Body.String())
	}
	if store.roles[0].Name != "Original" || store.roles[0].DefinitionVersion != 3 || len(store.auditEvents) != 1 {
		t.Fatalf("role=%#v audit=%#v", store.roles[0], store.auditEvents)
	}
}

func TestAccessVersionRestoreRequiresExactConfirmation(t *testing.T) {
	store := &fakeAccessStore{groups: []storage.AccessGroup{{ID: "ops", Kind: "custom"}}}
	mux := http.NewServeMux()
	New(Options{Access: store}).Register(mux)
	body, _ := json.Marshal(accessVersionRestoreRequest{Confirmation: "RESTORE"})
	request := httptest.NewRequest(http.MethodPost, "/api/v1/access/groups/ops/versions/1/restore", bytes.NewReader(body))
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
}
