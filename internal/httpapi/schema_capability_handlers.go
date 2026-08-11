package httpapi

import (
	"net/http"
	"time"
)

func (s Server) handleSchemaCapabilities(w http.ResponseWriter, r *http.Request) {
	if !allowReadMethod(w, r) {
		return
	}
	response := SchemaCapabilitiesResponse{ServerTime: time.Now().UTC()}
	if !s.requireSchemaRegistry(r.Context(), &response.ErrorMessage) {
		writeJSON(w, http.StatusOK, response)
		return
	}
	capabilities, err := s.schema.DiscoverCapabilities(r.Context(), s.schemaConfig(r.Context()))
	if err != nil {
		response.ErrorMessage = sanitizedOperationError(err)
		writeJSON(w, http.StatusOK, response)
		return
	}
	response.SchemaTypes = capabilities.SchemaTypes
	response.MetadataAdvertised = capabilities.MetadataAdvertised
	response.RuleSetAdvertised = capabilities.RuleSetAdvertised
	response.NormalizeAdvertised = capabilities.NormalizeAdvertised
	response.RestoreSupported = capabilities.RestoreSupported
	response.RestoreExplanation = capabilities.RestoreExplanation
	writeJSON(w, http.StatusOK, response)
}
