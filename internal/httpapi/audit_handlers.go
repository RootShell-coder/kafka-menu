package httpapi

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type auditCursor struct {
	Version    int    `json:"v"`
	ID         int64  `json:"id"`
	Filter     string `json:"filter,omitempty"`
	Principal  string `json:"principal,omitempty"`
	Cluster    string `json:"cluster,omitempty"`
	Operation  string `json:"operation,omitempty"`
	Result     string `json:"result,omitempty"`
	From       string `json:"from,omitempty"`
	To         string `json:"to,omitempty"`
	Descending bool   `json:"descending"`
	Fields     string `json:"fields,omitempty"`
}

func (s Server) handleAuditEvents(w http.ResponseWriter, r *http.Request) {
	if !allowReadMethod(w, r) {
		return
	}
	if s.audit == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "audit_unavailable", "audit store is not configured")
		return
	}
	request, cursor, ok := parseAuditListRequest(w, r)
	if !ok {
		return
	}
	listQuery := listQuery{Fields: strings.FieldsFunc(cursor.Fields, func(r rune) bool { return r == ',' })}
	listQuery.Timeout = request.Timeout
	ctx, cancel := listQuery.context(r.Context())
	defer cancel()
	page, err := s.audit.ListAuditEventsPage(ctx, request)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_list_failed", "audit events are unavailable")
		return
	}
	response := AuditListResponse{ServerTime: time.Now().UTC(), Events: auditEventRows(page.Events), Total: page.Total}
	if page.NextCursorID > 0 {
		cursor.ID = page.NextCursorID
		response.NextPageToken = encodeAuditCursor(cursor)
	}
	writeListJSON(w, http.StatusOK, response, "events", listQuery)
}

func parseAuditListRequest(w http.ResponseWriter, r *http.Request) (storage.AuditListRequest, auditCursor, bool) {
	query := r.URL.Query()
	sortField := strings.TrimSpace(query.Get("sort"))
	if sortField != "" && sortField != "updated" {
		writeAPIError(w, http.StatusBadRequest, "invalid_sort", "audit events can only be sorted by updated time")
		return storage.AuditListRequest{}, auditCursor{}, false
	}
	order := strings.ToLower(strings.TrimSpace(query.Get("order")))
	if order == "" {
		order = "desc"
	}
	if order != "asc" && order != "desc" {
		writeAPIError(w, http.StatusBadRequest, "invalid_sort_order", "order must be asc or desc")
		return storage.AuditListRequest{}, auditCursor{}, false
	}
	limit, ok := parseIntQuery(w, query, "page_size", 100)
	if !ok || limit < 1 || limit > 500 {
		if ok {
			writeAPIError(w, http.StatusBadRequest, "invalid_page_size", "page_size must be between 1 and 500")
		}
		return storage.AuditListRequest{}, auditCursor{}, false
	}
	result := strings.ToLower(strings.TrimSpace(query.Get("result")))
	if result != "" && result != "all" && result != "success" && result != "failure" {
		writeAPIError(w, http.StatusBadRequest, "invalid_result", "result must be all, success or failure")
		return storage.AuditListRequest{}, auditCursor{}, false
	}
	from, ok := parseOptionalRFC3339(w, query.Get("from"), "from")
	if !ok {
		return storage.AuditListRequest{}, auditCursor{}, false
	}
	to, ok := parseOptionalRFC3339(w, query.Get("to"), "to")
	if !ok {
		return storage.AuditListRequest{}, auditCursor{}, false
	}
	if !from.IsZero() && !to.IsZero() && from.After(to) {
		writeAPIError(w, http.StatusBadRequest, "invalid_time_range", "from must not be after to")
		return storage.AuditListRequest{}, auditCursor{}, false
	}
	fields, ok := parseFieldMask(w, query.Get("fields"), fieldSet("id", "time", "cluster", "operation", "target", "result", "principal", "principal_source", "principal_id", "principal_username", "principal_email", "session_id", "request_id", "remote_address", "effective_group_id", "capability", "decision_code", "decision_reason", "error_message"))
	if !ok {
		return storage.AuditListRequest{}, auditCursor{}, false
	}
	timeoutMilliseconds, ok := parseIntQuery(w, query, "timeout_ms", 0)
	if !ok {
		return storage.AuditListRequest{}, auditCursor{}, false
	}
	if timeoutMilliseconds != 0 && (timeoutMilliseconds < 100 || timeoutMilliseconds > 120000) {
		writeAPIError(w, http.StatusBadRequest, "invalid_timeout", "timeout_ms must be between 100 and 120000")
		return storage.AuditListRequest{}, auditCursor{}, false
	}
	cursor := auditCursor{Version: 1, Filter: normalized(query.Get("filter")), Principal: normalized(query.Get("principal")), Cluster: normalized(query.Get("cluster")), Operation: normalized(query.Get("operation")), Result: result, From: normalized(query.Get("from")), To: normalized(query.Get("to")), Descending: order == "desc", Fields: strings.Join(fields, ",")}
	if token := strings.TrimSpace(query.Get("page_token")); token != "" {
		decoded, err := decodeAuditCursor(token)
		if err != nil || !sameAuditCursorQuery(decoded, cursor) {
			writeAPIError(w, http.StatusBadRequest, "invalid_page_token", "page_token is invalid for these audit filters")
			return storage.AuditListRequest{}, auditCursor{}, false
		}
		cursor.ID = decoded.ID
	}
	return storage.AuditListRequest{Limit: limit, CursorID: cursor.ID, Descending: cursor.Descending, Filter: cursor.Filter, Principal: cursor.Principal, Cluster: cursor.Cluster, Operation: cursor.Operation, Result: result, From: from, To: to, Timeout: time.Duration(timeoutMilliseconds) * time.Millisecond}, cursor, true
}

func parseOptionalRFC3339(w http.ResponseWriter, value, name string) (time.Time, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return time.Time{}, true
	}
	parsed, err := time.Parse(time.RFC3339, value)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_time", name+" must use RFC3339")
		return time.Time{}, false
	}
	return parsed.UTC(), true
}

func normalized(value string) string { return strings.ToLower(strings.TrimSpace(value)) }
func sameAuditCursorQuery(a, b auditCursor) bool {
	return a.Version == 1 && a.ID > 0 && a.Descending == b.Descending && a.Fields == b.Fields && a.Filter == b.Filter && a.Principal == b.Principal && a.Cluster == b.Cluster && a.Operation == b.Operation && a.Result == b.Result && a.From == b.From && a.To == b.To
}
func encodeAuditCursor(cursor auditCursor) string {
	payload, _ := json.Marshal(cursor)
	return base64.RawURLEncoding.EncodeToString(payload)
}
func decodeAuditCursor(token string) (auditCursor, error) {
	payload, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return auditCursor{}, err
	}
	var cursor auditCursor
	err = json.Unmarshal(payload, &cursor)
	return cursor, err
}
