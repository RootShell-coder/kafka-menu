package httpapi

import (
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

func (s Server) handleSchemaSubjects(w http.ResponseWriter, r *http.Request) {
	if !allowReadMethod(w, r) {
		return
	}
	query, ok := parseListQuery(w, r, map[string]struct{}{"name": {}}, fieldSet("name"), "name")
	if !ok {
		return
	}
	ctx, cancel := query.context(r.Context())
	defer cancel()
	response := SchemaSubjectsResponse{ServerTime: time.Now().UTC()}
	if !s.requireSchemaRegistry(r.Context(), &response.ErrorMessage) {
		writeJSON(w, http.StatusOK, response)
		return
	}
	subjects, err := s.schema.ListSubjects(ctx, s.schemaConfig(ctx))
	if err != nil {
		response.ErrorMessage = err.Error()
		writeJSON(w, http.StatusOK, response)
		return
	}
	rows := schemaSubjectRows(subjects)
	if query.Filter != "" {
		filtered := rows[:0]
		for _, row := range rows {
			if strings.Contains(strings.ToLower(row.Name), query.Filter) {
				filtered = append(filtered, row)
			}
		}
		rows = filtered
	}
	sort.SliceStable(rows, func(i, j int) bool {
		if query.Desc {
			return strings.ToLower(rows[i].Name) > strings.ToLower(rows[j].Name)
		}
		return strings.ToLower(rows[i].Name) < strings.ToLower(rows[j].Name)
	})
	response.Subjects, response.Total, response.NextPageToken = pageSlice(rows, query)
	response.EndpointStatus = "online"
	writeListJSON(w, http.StatusOK, response, "subjects", query)
}

func (s Server) handleSchemaSubjectPath(w http.ResponseWriter, r *http.Request) {
	parts, ok := splitEscapedPath(w, strings.TrimPrefix(r.URL.Path, "/api/v1/schema-registry/subjects/"))
	if !ok {
		return
	}
	if len(parts) == 2 && parts[1] == "versions" && r.Method == http.MethodGet {
		s.handleSchemaVersions(w, r, parts[0])
		return
	}
	if len(parts) == 2 && parts[1] == "versions" && r.Method == http.MethodPost {
		s.handleRegisterSchema(w, r, parts[0])
		return
	}
	if len(parts) == 3 && parts[1] == "versions" && parts[2] == "preview" && r.Method == http.MethodPost {
		s.handlePreviewSchema(w, r, parts[0])
		return
	}
	if len(parts) == 3 && parts[1] == "versions" && (r.Method == http.MethodGet || r.Method == http.MethodDelete) {
		version, err := strconv.Atoi(parts[2])
		if err != nil || version <= 0 {
			writeAPIError(w, http.StatusBadRequest, "invalid_schema_version", "schema version must be positive")
			return
		}
		if r.Method == http.MethodDelete {
			s.handleDeleteSchemaVersion(w, r, parts[0], version)
		} else {
			s.handleSchema(w, r, parts[0], version)
		}
		return
	}
	if len(parts) == 4 && parts[1] == "versions" && parts[3] == "referenced-by" {
		version, err := strconv.Atoi(parts[2])
		if err != nil || version <= 0 {
			writeAPIError(w, http.StatusBadRequest, "invalid_schema_version", "schema version must be positive")
			return
		}
		s.handleSchemaReferencedBy(w, r, parts[0], version)
		return
	}
	if len(parts) == 2 && parts[1] == "config" && r.Method == http.MethodGet {
		s.handleSchemaSubjectConfig(w, r, parts[0])
		return
	}
	if len(parts) == 2 && parts[1] == "config" && r.Method == http.MethodPut {
		s.handleUpdateSchemaCompatibility(w, r, parts[0])
		return
	}
	if len(parts) == 2 && parts[1] == "config" && r.Method == http.MethodDelete {
		s.handleDeleteSchemaCompatibility(w, r, parts[0])
		return
	}
	if len(parts) == 1 && r.Method == http.MethodDelete {
		s.handleDeleteSchemaSubject(w, r, parts[0])
		return
	}
	writeAPIError(w, http.StatusNotFound, "not_found", "schema registry API path was not found")
}

func (s Server) handleSchemaVersions(w http.ResponseWriter, r *http.Request, subject string) {
	response := SchemaVersionsResponse{ServerTime: time.Now().UTC(), Subject: subject}
	if !s.requireSchemaRegistry(r.Context(), &response.ErrorMessage) {
		writeJSON(w, http.StatusOK, response)
		return
	}
	versions, err := s.schema.ListSubjectVersions(r.Context(), s.schemaConfig(r.Context()), subject)
	if err != nil {
		response.ErrorMessage = err.Error()
		writeJSON(w, http.StatusOK, response)
		return
	}
	response.Versions = versions
	response.Total = len(versions)
	writeJSON(w, http.StatusOK, response)
}

func (s Server) handleSchema(w http.ResponseWriter, r *http.Request, subject string, version int) {
	response := SchemaResponse{ServerTime: time.Now().UTC()}
	if !s.requireSchemaRegistry(r.Context(), &response.ErrorMessage) {
		writeJSON(w, http.StatusOK, response)
		return
	}
	schema, err := s.schema.GetSchema(r.Context(), s.schemaConfig(r.Context()), subject, version)
	if err != nil {
		response.ErrorMessage = err.Error()
		writeJSON(w, http.StatusOK, response)
		return
	}
	response.Schema = schemaRow(schema)
	writeJSON(w, http.StatusOK, response)
}

func (s Server) handleSchemaGlobalConfig(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPut {
		s.handleUpdateSchemaCompatibility(w, r, "")
		return
	}
	if !allowReadMethod(w, r) {
		return
	}
	response := CompatibilityResponse{ServerTime: time.Now().UTC()}
	if !s.requireSchemaRegistry(r.Context(), &response.ErrorMessage) {
		writeJSON(w, http.StatusOK, response)
		return
	}
	compatibility, err := s.schema.GetGlobalCompatibility(r.Context(), s.schemaConfig(r.Context()))
	if err != nil {
		response.ErrorMessage = err.Error()
		writeJSON(w, http.StatusOK, response)
		return
	}
	response.Level = compatibility.Level
	writeJSON(w, http.StatusOK, response)
}

func (s Server) handleSchemaSubjectConfig(w http.ResponseWriter, r *http.Request, subject string) {
	response := CompatibilityResponse{ServerTime: time.Now().UTC(), Subject: subject}
	if !s.requireSchemaRegistry(r.Context(), &response.ErrorMessage) {
		writeJSON(w, http.StatusOK, response)
		return
	}
	compatibility, err := s.schema.GetSubjectCompatibility(r.Context(), s.schemaConfig(r.Context()), subject)
	if err != nil {
		response.ErrorMessage = err.Error()
		writeJSON(w, http.StatusOK, response)
		return
	}
	response.Level = compatibility.Level
	response.Inherited = compatibility.Inherited
	writeJSON(w, http.StatusOK, response)
}

func splitEscapedPath(w http.ResponseWriter, path string) ([]string, bool) {
	rawParts := strings.Split(strings.Trim(path, "/"), "/")
	parts := make([]string, 0, len(rawParts))
	for _, part := range rawParts {
		if part == "" {
			continue
		}
		value, err := url.PathUnescape(part)
		if err != nil {
			writeAPIError(w, http.StatusBadRequest, "invalid_path", "invalid path value")
			return nil, false
		}
		parts = append(parts, value)
	}
	return parts, true
}
