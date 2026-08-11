package httpapi

import (
	"net/http"
	"strings"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
)

func (s Server) handleUpdateSchemaCompatibility(w http.ResponseWriter, r *http.Request, subject string) {
	target := strings.TrimSpace(subject)
	if target == "" {
		target = "GLOBAL"
	}
	if !s.requireMutationAudit(w) || !s.requireKafkaTargetAccess(w, r, access.CapabilitySchemaRegistryUpdateCompatibility, access.Target{SchemaSubject: subject}) {
		return
	}
	var input schemaCompatibilityRequest
	if !readJSON(w, r, &input) {
		return
	}
	input.Level = strings.ToUpper(strings.TrimSpace(input.Level))
	required := "SET COMPATIBILITY " + target + " " + input.Level
	if input.Confirmation != required {
		writeAPIError(w, http.StatusBadRequest, "confirmation_mismatch", "confirmation must exactly match "+required)
		return
	}
	var result schemaregistry.Compatibility
	details := map[string]any{"level": input.Level, "scope": target}
	if !s.recordSchemaMutation(w, r, access.CapabilitySchemaRegistryUpdateCompatibility, "schema.compatibility_update", target, details, func() error {
		var err error
		result, err = s.schema.UpdateCompatibility(r.Context(), s.schemaConfig(r.Context()), schemaregistry.UpdateCompatibilityRequest{Subject: subject, Level: input.Level})
		return err
	}) {
		return
	}
	writeJSON(w, http.StatusOK, SchemaMutationResponse{Success: true, Level: result.Level})
}

func (s Server) handleDeleteSchemaCompatibility(w http.ResponseWriter, r *http.Request, subject string) {
	if !s.requireMutationAudit(w) || !s.requireKafkaTargetAccess(w, r, access.CapabilitySchemaRegistryUpdateCompatibility, access.Target{SchemaSubject: subject}) {
		return
	}
	var input schemaCompatibilityRequest
	if !readJSON(w, r, &input) {
		return
	}
	required := "INHERIT COMPATIBILITY " + subject
	if input.Confirmation != required {
		writeAPIError(w, http.StatusBadRequest, "confirmation_mismatch", "confirmation must exactly match "+required)
		return
	}
	var result schemaregistry.Compatibility
	details := map[string]any{"scope": subject, "inherit_global": true}
	if !s.recordSchemaMutation(w, r, access.CapabilitySchemaRegistryUpdateCompatibility, "schema.compatibility_inherit", subject, details, func() error {
		var err error
		result, err = s.schema.DeleteSubjectCompatibility(r.Context(), s.schemaConfig(r.Context()), subject)
		return err
	}) {
		return
	}
	writeJSON(w, http.StatusOK, SchemaMutationResponse{Success: true, Level: result.Level})
}
