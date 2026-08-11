package httpapi

import (
	"net/http"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
)

const schemaPreviewTTL = 5 * time.Minute

func (s Server) handlePreviewSchema(w http.ResponseWriter, r *http.Request, subject string) {
	if !s.requireKafkaTargetAccess(w, r, access.CapabilitySchemaRegistryCreate, access.Target{SchemaSubject: subject}) {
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
	var configurationError string
	if !s.requireSchemaRegistry(r.Context(), &configurationError) {
		writeAPIError(w, http.StatusServiceUnavailable, "schema_registry_unavailable", configurationError)
		return
	}
	if err := s.validateSchemaAdvancedCapabilities(r.Context(), request); err != nil {
		writeAPIError(w, http.StatusBadRequest, "schema_capability_unsupported", sanitizedOperationError(err))
		return
	}
	references, err := loadMessageSchemaReferences(r.Context(), s.schema, s.schemaConfig(r.Context()), schemaregistry.Schema{References: request.References})
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_schema_reference", sanitizedOperationError(err))
		return
	}
	response := SchemaPreviewResponse{Diagnostics: schemaregistry.ValidateSchema(r.Context(), request.SchemaType, request.Schema, references)}
	response.Valid = len(response.Diagnostics) == 0
	if response.Valid {
		s.previewSchemaCompatibility(r, request, &response)
	}
	if response.Valid && (!response.ExistingSubject || (response.CompatibilityChecked && response.Compatible)) {
		expires := time.Now().UTC().Add(schemaPreviewTTL)
		response.PreviewToken, err = s.signSchemaPreview(r, request, response.BaseVersion, expires)
		if err != nil {
			writeAPIError(w, http.StatusInternalServerError, "preview_token_failed", "create schema preview token failed")
			return
		}
		response.ExpiresAt = expires.Format(time.RFC3339)
	}
	writeJSON(w, http.StatusOK, response)
}

func (s Server) previewSchemaCompatibility(r *http.Request, request schemaregistry.RegisterSchemaRequest, response *SchemaPreviewResponse) {
	subjects, err := s.schema.ListSubjects(r.Context(), s.schemaConfig(r.Context()))
	if err != nil {
		response.CompatibilityMessages = []string{sanitizedOperationError(err)}
		return
	}
	for _, subject := range subjects {
		if strings.TrimSpace(subject.Name) == request.Subject {
			response.ExistingSubject = true
			break
		}
	}
	if !response.ExistingSubject {
		response.Compatible = true
		response.CompatibilityMessages = []string{"New subject has no previous version to compare"}
		return
	}
	versions, err := s.schema.ListSubjectVersions(r.Context(), s.schemaConfig(r.Context()), request.Subject)
	if err != nil || len(versions) == 0 {
		message := "subject has no version available for concurrency preview"
		if err != nil {
			message = sanitizedOperationError(err)
		}
		response.CompatibilityMessages = []string{message}
		return
	}
	response.BaseVersion = versions[len(versions)-1]
	check, err := s.schema.CheckCompatibility(r.Context(), s.schemaConfig(r.Context()), request)
	response.CompatibilityChecked = err == nil
	if err != nil {
		response.CompatibilityMessages = []string{sanitizedOperationError(err)}
		return
	}
	response.Compatible = check.Compatible
	response.CompatibilityMessages = check.Messages
}
