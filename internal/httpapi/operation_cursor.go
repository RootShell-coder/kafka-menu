package httpapi

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type operationCursor struct {
	UpdatedAt  time.Time `json:"updated_at"`
	ID         string    `json:"id"`
	Descending bool      `json:"descending"`
	Fields     string    `json:"fields,omitempty"`
}

func parseOperationListRequest(w http.ResponseWriter, r *http.Request, clusterID, source, principalID string) (storage.OperationListRequest, bool) {
	query := r.URL.Query()
	limit, ok := parseIntQuery(w, query, "page_size", 100)
	if !ok {
		return storage.OperationListRequest{}, false
	}
	if limit < 1 || limit > 500 {
		writeAPIError(w, http.StatusBadRequest, "invalid_page_size", "page_size must be between 1 and 500")
		return storage.OperationListRequest{}, false
	}
	sortField := strings.TrimSpace(query.Get("sort"))
	if sortField != "" && sortField != "updated" {
		writeAPIError(w, http.StatusBadRequest, "invalid_sort", "operations can only be sorted by updated time")
		return storage.OperationListRequest{}, false
	}
	order := strings.ToLower(strings.TrimSpace(query.Get("order")))
	if order == "" {
		order = "desc"
	}
	if order != "asc" && order != "desc" {
		writeAPIError(w, http.StatusBadRequest, "invalid_sort_order", "order must be asc or desc")
		return storage.OperationListRequest{}, false
	}
	request := storage.OperationListRequest{ClusterID: clusterID, PrincipalSource: source, PrincipalID: principalID, Filter: query.Get("filter"), Limit: limit, Descending: order == "desc"}
	fields, ok := parseFieldMask(w, query.Get("fields"), fieldSet("id", "idempotency_key", "principal_source", "principal_id", "request_id", "cluster_id", "cluster_name", "operation", "status", "target_json", "result_json", "error_message", "created_at", "updated_at", "started_at", "completed_at"))
	if !ok {
		return storage.OperationListRequest{}, false
	}
	request.FieldMask = fields
	timeoutMilliseconds, ok := parseIntQuery(w, query, "timeout_ms", 0)
	if !ok {
		return storage.OperationListRequest{}, false
	}
	if timeoutMilliseconds != 0 && (timeoutMilliseconds < 100 || timeoutMilliseconds > 120000) {
		writeAPIError(w, http.StatusBadRequest, "invalid_timeout", "timeout_ms must be between 100 and 120000")
		return storage.OperationListRequest{}, false
	}
	request.Timeout = time.Duration(timeoutMilliseconds) * time.Millisecond
	if token := strings.TrimSpace(query.Get("page_token")); token != "" {
		cursor, err := decodeOperationCursor(token)
		if err != nil || cursor.Descending != request.Descending || cursor.Fields != strings.Join(request.FieldMask, ",") {
			writeAPIError(w, http.StatusBadRequest, "invalid_page_token", "page_token is invalid for this sort order")
			return storage.OperationListRequest{}, false
		}
		request.CursorUpdatedAt, request.CursorID = cursor.UpdatedAt, cursor.ID
	}
	return request, true
}

func encodeOperationCursor(record storage.OperationRecord, descending bool, fields ...[]string) string {
	mask := ""
	if len(fields) > 0 {
		mask = strings.Join(fields[0], ",")
	}
	payload, _ := json.Marshal(operationCursor{UpdatedAt: record.UpdatedAt, ID: record.ID, Descending: descending, Fields: mask})
	return base64.RawURLEncoding.EncodeToString(payload)
}

func decodeOperationCursor(token string) (operationCursor, error) {
	payload, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return operationCursor{}, err
	}
	var cursor operationCursor
	if err := json.Unmarshal(payload, &cursor); err != nil {
		return cursor, err
	}
	if cursor.UpdatedAt.IsZero() || strings.TrimSpace(cursor.ID) == "" {
		return cursor, fmt.Errorf("cursor is incomplete")
	}
	return cursor, nil
}
