package httpapi

import (
	"fmt"
	"net/http"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
)

const maxSchemaDeleteVersions = 1000

func (s Server) handleDeleteSchemaVersion(w http.ResponseWriter, r *http.Request, subject string, version int) {
	if !s.requireMutationAudit(w) || !s.requireKafkaTargetAccess(w, r, access.CapabilitySchemaRegistryDeleteVersion, access.Target{SchemaSubject: subject}) {
		return
	}
	var input schemaDeleteRequest
	if !readJSON(w, r, &input) {
		return
	}
	required := fmt.Sprintf("DELETE VERSION %s v%d", subject, version)
	if input.Permanent {
		required = "PERMANENT " + required
	}
	if input.Confirmation != required {
		writeAPIError(w, http.StatusBadRequest, "confirmation_mismatch", "confirmation must exactly match "+required)
		return
	}
	if ids, err := s.schema.ListReferencedBy(r.Context(), s.schemaConfig(r.Context()), subject, version); err != nil {
		writeAPIError(w, http.StatusBadGateway, "reference_check_failed", sanitizedOperationError(err))
		return
	} else if len(ids) > 0 {
		writeAPIError(w, http.StatusConflict, "schema_is_referenced", fmt.Sprintf("schema version is referenced by %d schemas", len(ids)))
		return
	}
	var deleted int
	details := map[string]any{"version": version, "permanent": input.Permanent}
	if !s.recordSchemaMutation(w, r, access.CapabilitySchemaRegistryDeleteVersion, "schema.version_delete", subject, details, func() error {
		var err error
		if input.Permanent {
			if _, err = s.schema.DeleteSubjectVersion(r.Context(), s.schemaConfig(r.Context()), schemaregistry.DeleteSubjectVersionRequest{Subject: subject, Version: version}); err != nil {
				return fmt.Errorf("soft delete schema version before permanent delete: %w", err)
			}
		}
		deleted, err = s.schema.DeleteSubjectVersion(r.Context(), s.schemaConfig(r.Context()), schemaregistry.DeleteSubjectVersionRequest{Subject: subject, Version: version, Permanent: input.Permanent})
		return err
	}) {
		return
	}
	writeJSON(w, http.StatusOK, SchemaMutationResponse{Success: true, Version: deleted})
}

func (s Server) handleDeleteSchemaSubject(w http.ResponseWriter, r *http.Request, subject string) {
	if !s.requireMutationAudit(w) || !s.requireKafkaTargetAccess(w, r, access.CapabilitySchemaRegistryDeleteSubject, access.Target{SchemaSubject: subject}) {
		return
	}
	var input schemaDeleteRequest
	if !readJSON(w, r, &input) {
		return
	}
	required := "DELETE SUBJECT " + subject
	if input.Permanent {
		required = "PERMANENT " + required
	}
	if input.Confirmation != required {
		writeAPIError(w, http.StatusBadRequest, "confirmation_mismatch", "confirmation must exactly match "+required)
		return
	}
	versions, err := s.schema.ListSubjectVersions(r.Context(), s.schemaConfig(r.Context()), subject)
	if err != nil || len(versions) > maxSchemaDeleteVersions {
		message := "subject version inventory is unavailable"
		if err == nil {
			message = fmt.Sprintf("subject exceeds delete safety limit of %d versions", maxSchemaDeleteVersions)
		}
		writeAPIError(w, http.StatusConflict, "subject_delete_check_failed", message)
		return
	}
	for _, version := range versions {
		ids, checkErr := s.schema.ListReferencedBy(r.Context(), s.schemaConfig(r.Context()), subject, version)
		if checkErr != nil || len(ids) > 0 {
			writeAPIError(w, http.StatusConflict, "schema_is_referenced", fmt.Sprintf("subject version %d is referenced or could not be verified", version))
			return
		}
	}
	var deleted []int
	details := map[string]any{"version_count": len(versions), "permanent": input.Permanent}
	if !s.recordSchemaMutation(w, r, access.CapabilitySchemaRegistryDeleteSubject, "schema.subject_delete", subject, details, func() error {
		var callErr error
		if input.Permanent {
			if _, callErr = s.schema.DeleteSubject(r.Context(), s.schemaConfig(r.Context()), schemaregistry.DeleteSubjectRequest{Subject: subject}); callErr != nil {
				return fmt.Errorf("soft delete schema subject before permanent delete: %w", callErr)
			}
		}
		deleted, callErr = s.schema.DeleteSubject(r.Context(), s.schemaConfig(r.Context()), schemaregistry.DeleteSubjectRequest{Subject: subject, Permanent: input.Permanent})
		return callErr
	}) {
		return
	}
	writeJSON(w, http.StatusOK, SchemaMutationResponse{Success: true, Versions: deleted})
}
