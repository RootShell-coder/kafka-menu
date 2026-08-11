package httpapi

import (
	"encoding/base64"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type certificateMaterialRequest struct {
	ID       string `json:"id"`
	Kind     string `json:"kind"`
	Material string `json:"material_base64"`
}

func (s Server) handleCertificateMaterials(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost {
		s.handleAddCertificateMaterial(w, r)
		return
	}
	if !allowReadMethod(w, r) {
		return
	}
	if !s.requireCertificateMaterialStore(w) {
		return
	}
	materials, err := s.certificateMaterials.ListCertificateMaterials(r.Context())
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "storage_error", "list certificate materials failed")
		return
	}
	rows := certificateMaterialRows(materials)
	writeJSON(w, http.StatusOK, CertificateMaterialListResponse{
		ServerTime: time.Now().UTC(),
		Materials:  rows,
		Total:      len(rows),
	})
}

func (s Server) handleCertificateMaterialPath(w http.ResponseWriter, r *http.Request) {
	id := strings.Trim(strings.TrimPrefix(r.URL.Path, "/api/v1/certificates/"), "/")
	if id == "" || strings.Contains(id, "/") {
		writeAPIError(w, http.StatusNotFound, "not_found", "certificate material not found")
		return
	}
	switch r.Method {
	case http.MethodPut:
		s.handleReplaceCertificateMaterial(w, r, id)
	case http.MethodDelete:
		s.handleDeleteCertificateMaterial(w, r, id)
	default:
		w.Header().Set("Allow", "PUT, DELETE")
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	}
}

func (s Server) handleAddCertificateMaterial(w http.ResponseWriter, r *http.Request) {
	if !s.requireCertificateMutation(w, r, access.CapabilitySecretCreate) {
		return
	}
	var request certificateMaterialRequest
	if !readJSON(w, r, &request) {
		return
	}
	request.ID = strings.TrimSpace(request.ID)
	request.Kind = strings.TrimSpace(request.Kind)
	material, err := base64.StdEncoding.DecodeString(request.Material)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_material", "certificate material encoding is invalid")
		return
	}
	event := s.certificateAuditEvent(r, "certificate.add", request.ID, request.Kind, true, "")
	if err := s.certificateMutations.Add(r.Context(), request.ID, request.Kind, material, event); err != nil {
		_ = s.recordCertificateAudit(r, "certificate.add", request.ID, request.Kind, false, "certificate material validation or storage failed")
		writeAPIError(w, http.StatusBadRequest, "certificate_add_failed", "certificate material validation or storage failed")
		return
	}
	stored, err := s.certificateMaterials.GetCertificateMaterial(r.Context(), request.ID)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "storage_error", "load certificate metadata failed")
		return
	}
	writeJSON(w, http.StatusCreated, CertificateMaterialResponse{ServerTime: time.Now().UTC(), Material: certificateMaterialRows([]storage.CertificateMaterial{stored})[0]})
}

func (s Server) handleReplaceCertificateMaterial(w http.ResponseWriter, r *http.Request, id string) {
	if !s.requireCertificateMutation(w, r, access.CapabilitySecretUpdate) {
		return
	}
	var request certificateMaterialRequest
	if !readJSON(w, r, &request) {
		return
	}
	material, err := base64.StdEncoding.DecodeString(request.Material)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_material", "certificate material encoding is invalid")
		return
	}
	event := s.certificateAuditEvent(r, "certificate.replace", id, "", true, "")
	if err := s.certificateMutations.Replace(r.Context(), id, material, event); err != nil {
		_ = s.recordCertificateAudit(r, "certificate.replace", id, "", false, "certificate replacement validation or connection test failed")
		writeAPIError(w, http.StatusBadRequest, "certificate_replace_failed", "certificate replacement validation or connection test failed")
		return
	}
	stored, err := s.certificateMaterials.GetCertificateMaterial(r.Context(), id)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "storage_error", "load certificate metadata failed")
		return
	}
	writeJSON(w, http.StatusOK, CertificateMaterialResponse{ServerTime: time.Now().UTC(), Material: certificateMaterialRows([]storage.CertificateMaterial{stored})[0]})
}

func (s Server) handleDeleteCertificateMaterial(w http.ResponseWriter, r *http.Request, id string) {
	if !s.requireCertificateMutation(w, r, access.CapabilitySecretDelete) {
		return
	}
	event := s.certificateAuditEvent(r, "certificate.delete", id, "", true, "")
	if err := s.certificateMutations.Delete(r.Context(), id, event); err != nil {
		_ = s.recordCertificateAudit(r, "certificate.delete", id, "", false, "certificate deletion failed")
		if errors.Is(err, storage.ErrCertificateMaterialInUse) {
			writeAPIError(w, http.StatusConflict, "certificate_in_use", "certificate material is in use")
			return
		}
		writeAPIError(w, http.StatusBadRequest, "certificate_delete_failed", "certificate deletion failed")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s Server) requireCertificateMutation(w http.ResponseWriter, r *http.Request, capability access.Capability) bool {
	if s.certificateMutations == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "certificate_storage_unavailable", "certificate storage is unavailable")
		return false
	}
	if !s.requireCertificateMaterialStore(w) {
		return false
	}
	request := access.EvaluationRequest{Capability: capability}
	decision, err := s.evaluatePrincipalAccess(r.Context(), s.currentPrincipal(r), request)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "effective_access_failed", "effective access is unavailable")
		return false
	}
	if !decision.Allowed {
		_ = s.recordAuthorizationDeniedAudit(r, request, decision.Reason)
		writeAPIError(w, http.StatusForbidden, "forbidden", decision.Reason)
		return false
	}
	return true
}

func (s Server) requireCertificateMaterialStore(w http.ResponseWriter) bool {
	if s.certificateMaterials != nil {
		return true
	}
	writeAPIError(w, http.StatusServiceUnavailable, "certificate_storage_unavailable", "certificate storage is unavailable")
	return false
}
