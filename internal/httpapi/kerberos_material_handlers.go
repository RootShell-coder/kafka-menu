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

type kerberosMaterialRequest struct {
	ID       string `json:"id"`
	Kind     string `json:"kind"`
	Material string `json:"material_base64"`
}

func (s Server) handleKerberosMaterials(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost {
		s.handleAddKerberosMaterial(w, r)
		return
	}
	if !allowReadMethod(w, r) || !s.requireKerberosMaterialStore(w) {
		return
	}
	materials, err := s.kerberosMaterials.ListKerberosMaterials(r.Context())
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "storage_error", "list kerberos materials failed")
		return
	}
	rows := kerberosMaterialRows(materials)
	writeJSON(w, http.StatusOK, KerberosMaterialListResponse{ServerTime: time.Now().UTC(), Materials: rows, Total: len(rows)})
}

func (s Server) handleKerberosMaterialPath(w http.ResponseWriter, r *http.Request) {
	id := strings.Trim(strings.TrimPrefix(r.URL.Path, "/api/v1/kerberos-materials/"), "/")
	if id == "" || strings.Contains(id, "/") {
		writeAPIError(w, http.StatusNotFound, "not_found", "kerberos material not found")
		return
	}
	switch r.Method {
	case http.MethodPut:
		s.handleReplaceKerberosMaterial(w, r, id)
	case http.MethodDelete:
		s.handleDeleteKerberosMaterial(w, r, id)
	default:
		w.Header().Set("Allow", "PUT, DELETE")
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	}
}

func (s Server) handleAddKerberosMaterial(w http.ResponseWriter, r *http.Request) {
	if !s.requireKerberosMutation(w, r, access.CapabilitySecretCreate) {
		return
	}
	var request kerberosMaterialRequest
	if !readJSON(w, r, &request) {
		return
	}
	request.ID, request.Kind = strings.TrimSpace(request.ID), strings.TrimSpace(request.Kind)
	material, err := base64.StdEncoding.DecodeString(request.Material)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_material", "kerberos material encoding is invalid")
		return
	}
	event := s.kerberosAuditEvent(r, "kerberos.add", request.ID, request.Kind, true, "")
	if err := s.kerberosMutations.Add(r.Context(), request.ID, request.Kind, material, event); err != nil {
		_ = s.recordKerberosAudit(r, "kerberos.add", request.ID, request.Kind, false, "kerberos material validation or storage failed")
		writeAPIError(w, http.StatusBadRequest, "kerberos_add_failed", "kerberos material validation or storage failed")
		return
	}
	s.writeKerberosMaterial(w, r, request.ID, http.StatusCreated)
}

func (s Server) handleReplaceKerberosMaterial(w http.ResponseWriter, r *http.Request, id string) {
	if !s.requireKerberosMutation(w, r, access.CapabilitySecretUpdate) {
		return
	}
	var request kerberosMaterialRequest
	if !readJSON(w, r, &request) {
		return
	}
	material, err := base64.StdEncoding.DecodeString(request.Material)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_material", "kerberos material encoding is invalid")
		return
	}
	event := s.kerberosAuditEvent(r, "kerberos.replace", id, "", true, "")
	if err := s.kerberosMutations.Replace(r.Context(), id, material, event); err != nil {
		_ = s.recordKerberosAudit(r, "kerberos.replace", id, "", false, "kerberos replacement validation or connection test failed")
		writeAPIError(w, http.StatusBadRequest, "kerberos_replace_failed", "kerberos replacement validation or connection test failed")
		return
	}
	s.writeKerberosMaterial(w, r, id, http.StatusOK)
}

func (s Server) handleDeleteKerberosMaterial(w http.ResponseWriter, r *http.Request, id string) {
	if !s.requireKerberosMutation(w, r, access.CapabilitySecretDelete) {
		return
	}
	event := s.kerberosAuditEvent(r, "kerberos.delete", id, "", true, "")
	if err := s.kerberosMutations.Delete(r.Context(), id, event); err != nil {
		_ = s.recordKerberosAudit(r, "kerberos.delete", id, "", false, "kerberos deletion failed")
		if errors.Is(err, storage.ErrKerberosMaterialInUse) {
			writeAPIError(w, http.StatusConflict, "kerberos_in_use", "kerberos material is in use")
			return
		}
		writeAPIError(w, http.StatusBadRequest, "kerberos_delete_failed", "kerberos deletion failed")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s Server) writeKerberosMaterial(w http.ResponseWriter, r *http.Request, id string, status int) {
	stored, err := s.kerberosMaterials.GetKerberosMaterial(r.Context(), id)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "storage_error", "load kerberos metadata failed")
		return
	}
	writeJSON(w, status, KerberosMaterialResponse{ServerTime: time.Now().UTC(), Material: kerberosMaterialRows([]storage.KerberosMaterial{stored})[0]})
}

func (s Server) requireKerberosMutation(w http.ResponseWriter, r *http.Request, capability access.Capability) bool {
	if s.kerberosMutations == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "kerberos_storage_unavailable", "kerberos storage is unavailable")
		return false
	}
	if !s.requireKerberosMaterialStore(w) {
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

func (s Server) requireKerberosMaterialStore(w http.ResponseWriter) bool {
	if s.kerberosMaterials != nil {
		return true
	}
	writeAPIError(w, http.StatusServiceUnavailable, "kerberos_storage_unavailable", "kerberos storage is unavailable")
	return false
}
