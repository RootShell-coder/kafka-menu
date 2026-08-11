package httpapi

import (
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func (s Server) handleKSQLInfo(w http.ResponseWriter, r *http.Request) {
	if !allowReadMethod(w, r) {
		return
	}
	response := KSQLInfoResponse{ServerTime: time.Now().UTC()}
	if !s.requireKSQLDB(r.Context(), &response.ErrorMessage) {
		writeJSON(w, http.StatusOK, response)
		return
	}
	info, err := s.ksql.ServerInfo(r.Context(), s.ksqlConfig(r.Context()))
	s.updateSelectedPlatformEndpointHealth(r.Context(), storage.PlatformKSQLDB, err)
	if err != nil {
		response.ErrorMessage = err.Error()
		writeJSON(w, http.StatusOK, response)
		return
	}
	response.Info = ksqlInfoRow(info)
	writeJSON(w, http.StatusOK, response)
}

func (s Server) handleKSQLObjects(w http.ResponseWriter, r *http.Request) {
	if !allowReadMethod(w, r) {
		return
	}
	query, ok := parseListQuery(w, r, map[string]struct{}{"name": {}, "kind": {}, "topic": {}, "status": {}}, fieldSet("kind", "name", "topic", "key_format", "value_format", "status"), "name")
	if !ok {
		return
	}
	ctx, cancel := query.context(r.Context())
	defer cancel()
	response := KSQLObjectsResponse{ServerTime: time.Now().UTC()}
	if !s.requireKSQLDB(r.Context(), &response.ErrorMessage) {
		writeJSON(w, http.StatusOK, response)
		return
	}
	objects, err := s.ksql.ListMetadata(ctx, s.ksqlConfig(ctx))
	if err != nil {
		response.ErrorMessage = err.Error()
		writeJSON(w, http.StatusOK, response)
		return
	}
	rows := ksqlObjectRows(objects)
	if query.Filter != "" {
		filtered := rows[:0]
		for _, row := range rows {
			if strings.Contains(strings.ToLower(strings.Join([]string{row.Name, row.Kind, row.Topic, row.Status}, "\x00")), query.Filter) {
				filtered = append(filtered, row)
			}
		}
		rows = filtered
	}
	value := func(row KSQLObjectRow) string {
		switch query.Sort {
		case "kind":
			return row.Kind
		case "topic":
			return row.Topic
		case "status":
			return row.Status
		default:
			return row.Name
		}
	}
	sort.SliceStable(rows, func(i, j int) bool {
		left, right := strings.ToLower(value(rows[i])), strings.ToLower(value(rows[j]))
		if left == right {
			left, right = strings.ToLower(rows[i].Name), strings.ToLower(rows[j].Name)
		}
		if query.Desc {
			return left > right
		}
		return left < right
	})
	response.Objects, response.Total, response.NextPageToken = pageSlice(rows, query)
	writeListJSON(w, http.StatusOK, response, "objects", query)
}

func (s Server) handleKSQLSourcePath(w http.ResponseWriter, r *http.Request) {
	if !allowReadMethod(w, r) {
		return
	}
	name := strings.Trim(strings.TrimPrefix(r.URL.Path, "/api/v1/ksqldb/sources/"), "/")
	parts, ok := splitEscapedPath(w, name)
	if !ok {
		return
	}
	if len(parts) != 1 {
		writeAPIError(w, http.StatusNotFound, "not_found", "ksqlDB source API path was not found")
		return
	}
	response := KSQLDetailResponse{ServerTime: time.Now().UTC()}
	if !s.requireKSQLDB(r.Context(), &response.ErrorMessage) {
		writeJSON(w, http.StatusOK, response)
		return
	}
	detail, err := s.ksql.DescribeSource(r.Context(), s.ksqlConfig(r.Context()), parts[0])
	if err != nil {
		response.ErrorMessage = err.Error()
		writeJSON(w, http.StatusOK, response)
		return
	}
	response.Detail = ksqlDetailRow(detail)
	writeJSON(w, http.StatusOK, response)
}

func (s Server) handleKSQLQueryPath(w http.ResponseWriter, r *http.Request) {
	id := strings.Trim(strings.TrimPrefix(r.URL.Path, "/api/v1/ksqldb/queries/"), "/")
	parts, ok := splitEscapedPath(w, id)
	if !ok {
		return
	}
	if len(parts) == 2 && parts[1] == "terminate" {
		s.handleKSQLTerminate(w, r, parts[0])
		return
	}
	if !allowReadMethod(w, r) {
		return
	}
	if len(parts) != 1 {
		writeAPIError(w, http.StatusNotFound, "not_found", "ksqlDB query API path was not found")
		return
	}
	response := KSQLDetailResponse{ServerTime: time.Now().UTC()}
	if !s.requireKSQLDB(r.Context(), &response.ErrorMessage) {
		writeJSON(w, http.StatusOK, response)
		return
	}
	detail, err := s.ksql.ExplainQuery(r.Context(), s.ksqlConfig(r.Context()), parts[0])
	if err != nil {
		response.ErrorMessage = err.Error()
		writeJSON(w, http.StatusOK, response)
		return
	}
	response.Detail = ksqlDetailRow(detail)
	writeJSON(w, http.StatusOK, response)
}

func (s Server) handleKSQLPullQuery(w http.ResponseWriter, r *http.Request) {
	if !allowReadMethod(w, r) {
		return
	}
	source := strings.TrimSpace(r.URL.Query().Get("source"))
	if source == "" {
		writeAPIError(w, http.StatusBadRequest, "invalid_ksql_query", "source query parameter is required")
		return
	}
	limit := 50
	if value := strings.TrimSpace(r.URL.Query().Get("limit")); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil {
			writeAPIError(w, http.StatusBadRequest, "invalid_ksql_query", "limit must be an integer")
			return
		}
		limit = parsed
	}
	response := KSQLQueryResponse{ServerTime: time.Now().UTC()}
	if !s.requireKSQLDB(r.Context(), &response.ErrorMessage) {
		writeJSON(w, http.StatusOK, response)
		return
	}
	result, err := s.ksql.PullQuery(r.Context(), s.ksqlConfig(r.Context()), source, limit)
	if err != nil {
		response.ErrorMessage = err.Error()
		writeJSON(w, http.StatusOK, response)
		return
	}
	response.Result = ksqlQueryResult(result)
	writeJSON(w, http.StatusOK, response)
}
