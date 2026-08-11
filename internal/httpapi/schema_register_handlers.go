package httpapi

import (
	"net/http"

	"github.com/RootShell-coder/kafka-menu/internal/access"
)

func (s Server) handleRegisterSchema(w http.ResponseWriter, r *http.Request, subject string) {
	if !s.requireMutationAudit(w) || !s.requireKafkaTargetAccess(w, r, access.CapabilitySchemaRegistryCreate, access.Target{SchemaSubject: subject}) {
		return
	}
	var input schemaVersionMutationRequest
	if !readJSON(w, r, &input) {
		return
	}
	request, err := schemaRegisterRequest(subject, input)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_schema", err.Error())
		return
	}
	if input.Confirmation != "REGISTER "+request.Subject {
		writeAPIError(w, http.StatusBadRequest, "confirmation_mismatch", "confirmation must exactly match REGISTER "+request.Subject)
		return
	}
	claims, err := s.verifySchemaPreview(r, input.PreviewToken, request)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_preview_token", err.Error())
		return
	}
	baseVersion, err := s.currentSchemaBaseVersion(r, request.Subject)
	if err != nil {
		writeAPIError(w, http.StatusBadGateway, "schema_registry_unavailable", sanitizedOperationError(err))
		return
	}
	if baseVersion != claims.BaseVersion {
		writeAPIError(w, http.StatusConflict, "schema_concurrent_update", "schema subject changed after preview; review the latest version and preview again")
		return
	}
	details := map[string]any{"schema_type": request.SchemaType, "reference_count": len(request.References)}
	var resultID int
	if !s.recordSchemaMutation(w, r, access.CapabilitySchemaRegistryCreate, "schema.register", request.Subject, details, func() error {
		result, callErr := s.schema.RegisterSchema(r.Context(), s.schemaConfig(r.Context()), request)
		resultID = result.ID
		return callErr
	}) {
		return
	}
	writeJSON(w, http.StatusOK, SchemaMutationResponse{Success: true, ID: resultID})
}

func (s Server) currentSchemaBaseVersion(r *http.Request, subject string) (int, error) {
	subjects, err := s.schema.ListSubjects(r.Context(), s.schemaConfig(r.Context()))
	if err != nil {
		return 0, err
	}
	for _, item := range subjects {
		if item.Name != subject {
			continue
		}
		versions, err := s.schema.ListSubjectVersions(r.Context(), s.schemaConfig(r.Context()), subject)
		if err != nil || len(versions) == 0 {
			return 0, err
		}
		return versions[len(versions)-1], nil
	}
	return 0, nil
}
