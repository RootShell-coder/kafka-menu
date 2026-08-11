package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestKerberosMaterialAPIExposesMetadataOnlyAndMutatesWriteOnly(t *testing.T) {
	store := &fakeKerberosMaterialStore{materials: map[string]storage.KerberosMaterial{"team-config": {ID: "team-config", Kind: "config", ReferenceCount: 1}}}
	mutator := &fakeKerberosMaterialMutator{store: store}
	mux := http.NewServeMux()
	New(Options{KerberosMaterials: store, KerberosMutations: mutator}).Register(mux)

	list := httptest.NewRecorder()
	mux.ServeHTTP(list, httptest.NewRequest(http.MethodGet, "/api/v1/kerberos-materials", nil))
	if list.Code != http.StatusOK || !strings.Contains(list.Body.String(), `"id":"team-config"`) || strings.Contains(list.Body.String(), "material_base64") {
		t.Fatalf("list status=%d body=%s", list.Code, list.Body.String())
	}

	addRequest := httptest.NewRequest(http.MethodPost, "/api/v1/kerberos-materials", strings.NewReader(`{"id":"team-keytab","kind":"keytab","material_base64":"BQIAAQ=="}`))
	addCSRF(t, mux, addRequest)
	added := httptest.NewRecorder()
	mux.ServeHTTP(added, addRequest)
	if added.Code != http.StatusCreated || mutator.addCalls != 1 || strings.Contains(added.Body.String(), "BQIAAQ") {
		t.Fatalf("add status=%d body=%s calls=%d", added.Code, added.Body.String(), mutator.addCalls)
	}

	deleteRequest := httptest.NewRequest(http.MethodDelete, "/api/v1/kerberos-materials/team-config", nil)
	addCSRF(t, mux, deleteRequest)
	deleted := httptest.NewRecorder()
	mux.ServeHTTP(deleted, deleteRequest)
	if deleted.Code != http.StatusConflict || !strings.Contains(deleted.Body.String(), `"code":"kerberos_in_use"`) {
		t.Fatalf("delete status=%d body=%s", deleted.Code, deleted.Body.String())
	}
}

func TestKerberosMaterialAPIRequiresConfiguredStorage(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{}).Register(mux)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/kerberos-materials", nil))
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
}

type fakeKerberosMaterialStore struct {
	materials map[string]storage.KerberosMaterial
}

func (s *fakeKerberosMaterialStore) ListKerberosMaterials(context.Context) ([]storage.KerberosMaterial, error) {
	result := make([]storage.KerberosMaterial, 0, len(s.materials))
	for _, material := range s.materials {
		result = append(result, material)
	}
	return result, nil
}
func (s *fakeKerberosMaterialStore) GetKerberosMaterial(_ context.Context, id string) (storage.KerberosMaterial, error) {
	material, ok := s.materials[id]
	if !ok {
		return storage.KerberosMaterial{}, storage.ErrNotFound
	}
	return material, nil
}

type fakeKerberosMaterialMutator struct {
	store    *fakeKerberosMaterialStore
	addCalls int
}

func (m *fakeKerberosMaterialMutator) Add(_ context.Context, id, kind string, _ []byte, _ storage.AuditEvent) error {
	m.addCalls++
	m.store.materials[id] = storage.KerberosMaterial{ID: id, Kind: kind}
	return nil
}
func (m *fakeKerberosMaterialMutator) Replace(context.Context, string, []byte, storage.AuditEvent) error {
	return nil
}
func (m *fakeKerberosMaterialMutator) Delete(_ context.Context, id string, _ storage.AuditEvent) error {
	if m.store.materials[id].ReferenceCount > 0 {
		return storage.ErrKerberosMaterialInUse
	}
	if _, ok := m.store.materials[id]; !ok {
		return errors.New("not found")
	}
	delete(m.store.materials, id)
	return nil
}
