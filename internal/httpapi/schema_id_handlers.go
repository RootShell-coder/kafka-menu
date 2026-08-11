package httpapi

import (
	"net/http"
	"strconv"
	"strings"
	"time"
)

func (s Server) handleSchemaIDPath(w http.ResponseWriter, r *http.Request) {
	if !allowReadMethod(w, r) {
		return
	}
	value := strings.Trim(strings.TrimPrefix(r.URL.Path, "/api/v1/schema-registry/schemas/ids/"), "/")
	id, err := strconv.Atoi(value)
	if err != nil || id < 0 {
		writeAPIError(w, http.StatusBadRequest, "invalid_schema_id", "schema ID must not be negative")
		return
	}
	response := SchemaIDResponse{ServerTime: time.Now().UTC()}
	if !s.requireSchemaRegistry(r.Context(), &response.ErrorMessage) {
		writeJSON(w, http.StatusOK, response)
		return
	}
	ctx := r.Context()
	schema, schemaErr := s.schema.GetSchemaByID(ctx, s.schemaConfig(ctx), id)
	versions, versionsErr := s.schema.ListSchemaVersionsByID(ctx, s.schemaConfig(ctx), id)
	if schemaErr != nil {
		response.ErrorMessage = schemaErr.Error()
	} else if versionsErr != nil {
		response.ErrorMessage = versionsErr.Error()
	} else {
		response.Schema = schemaRow(schema)
		for _, version := range versions {
			response.Versions = append(response.Versions, SchemaVersionRow{Subject: version.Subject, Version: version.Version})
		}
	}
	writeJSON(w, http.StatusOK, response)
}
