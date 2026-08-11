package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type fakeCertificateMutator struct {
	added []byte
	err   error
}

func (f *fakeCertificateMutator) Add(_ context.Context, _, _ string, material []byte, _ storage.AuditEvent) error {
	f.added = append([]byte(nil), material...)
	return f.err
}
func (f *fakeCertificateMutator) Replace(context.Context, string, []byte, storage.AuditEvent) error {
	return f.err
}
func (f *fakeCertificateMutator) Delete(context.Context, string, storage.AuditEvent) error {
	return f.err
}

type fakeCertificateMaterialStore struct {
	materials []storage.CertificateMaterial
	err       error
}

func (f fakeCertificateMaterialStore) ListCertificateMaterials(context.Context) ([]storage.CertificateMaterial, error) {
	return f.materials, f.err
}

func (f fakeCertificateMaterialStore) GetCertificateMaterial(_ context.Context, id string) (storage.CertificateMaterial, error) {
	if f.err != nil {
		return storage.CertificateMaterial{}, f.err
	}
	for _, material := range f.materials {
		if material.ID == id {
			return material, nil
		}
	}
	return storage.CertificateMaterial{}, storage.ErrNotFound
}

func TestCertificateMaterialsEndpointReturnsSafeMetadataOnly(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{CertificateMaterials: fakeCertificateMaterialStore{materials: []storage.CertificateMaterial{{
		ID:             "team-a-ca",
		Kind:           "ca",
		ReferenceCount: 2,
		CreatedAt:      time.Now().UTC(),
	}}}}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/certificates", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d: %s", response.Code, http.StatusOK, response.Body.String())
	}
	if strings.Contains(strings.ToLower(response.Body.String()), "pem") || strings.Contains(strings.ToLower(response.Body.String()), "path") {
		t.Fatalf("certificate API exposed unsafe data: %s", response.Body.String())
	}
	var body CertificateMaterialListResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Total != 1 || body.Materials[0].ID != "team-a-ca" || body.Materials[0].ReferenceCount != 2 {
		t.Fatalf("unexpected certificate response: %#v", body)
	}
}

func TestCertificateMaterialsEndpointRequiresStorage(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/certificates", nil))
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusServiceUnavailable)
	}
}

func TestAddCertificateMaterialDoesNotEchoContent(t *testing.T) {
	store := fakeCertificateMaterialStore{materials: []storage.CertificateMaterial{{ID: "team-ca", Kind: "ca"}}}
	mutator := &fakeCertificateMutator{}
	mux := http.NewServeMux()
	New(Options{CertificateMaterials: store, CertificateMutations: mutator}).Register(mux)
	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/api/v1/certificates", bytes.NewBufferString(`{"id":"team-ca","kind":"ca","material_base64":"c2VjcmV0LXBlbQ=="}`))
	addCSRF(t, mux, request)
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusCreated {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	if string(mutator.added) != "secret-pem" {
		t.Fatalf("unexpected decoded material: %q", mutator.added)
	}
	if strings.Contains(response.Body.String(), "c2VjcmV0") || strings.Contains(response.Body.String(), "secret-pem") {
		t.Fatalf("response exposed material: %s", response.Body.String())
	}
}
