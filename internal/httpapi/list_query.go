package httpapi

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"
)

type listQuery struct {
	Offset   int
	After    string
	PageSize int
	Filter   string
	Sort     string
	Desc     bool
	Fields   []string
	Timeout  time.Duration
}

type listCursor struct {
	Version int    `json:"v"`
	Offset  int    `json:"offset"`
	Filter  string `json:"filter,omitempty"`
	Sort    string `json:"sort"`
	Desc    bool   `json:"desc,omitempty"`
	Fields  string `json:"fields,omitempty"`
	After   string `json:"after,omitempty"`
}

func parseListQuery(w http.ResponseWriter, r *http.Request, allowedSort, allowedFields map[string]struct{}, defaultSort string) (listQuery, bool) {
	query := r.URL.Query()
	pageSize, ok := parseIntQuery(w, query, "page_size", 100)
	if !ok {
		return listQuery{}, false
	}
	if pageSize < 1 || pageSize > 500 {
		writeAPIError(w, http.StatusBadRequest, "invalid_page_size", "page_size must be between 1 and 500")
		return listQuery{}, false
	}
	sortField := strings.TrimSpace(query.Get("sort"))
	if sortField == "" {
		sortField = defaultSort
	}
	if _, ok := allowedSort[sortField]; !ok {
		writeAPIError(w, http.StatusBadRequest, "invalid_sort", "sort field is not supported")
		return listQuery{}, false
	}
	order := strings.ToLower(strings.TrimSpace(query.Get("order")))
	if order == "" {
		order = "asc"
	}
	if order != "asc" && order != "desc" {
		writeAPIError(w, http.StatusBadRequest, "invalid_sort_order", "order must be asc or desc")
		return listQuery{}, false
	}
	fields, ok := parseFieldMask(w, query.Get("fields"), allowedFields)
	if !ok {
		return listQuery{}, false
	}
	timeoutMilliseconds, ok := parseIntQuery(w, query, "timeout_ms", 0)
	if !ok {
		return listQuery{}, false
	}
	if timeoutMilliseconds != 0 && (timeoutMilliseconds < 100 || timeoutMilliseconds > 120000) {
		writeAPIError(w, http.StatusBadRequest, "invalid_timeout", "timeout_ms must be between 100 and 120000")
		return listQuery{}, false
	}
	result := listQuery{PageSize: pageSize, Filter: strings.ToLower(strings.TrimSpace(query.Get("filter"))), Sort: sortField, Desc: order == "desc", Fields: fields, Timeout: time.Duration(timeoutMilliseconds) * time.Millisecond}
	if token := strings.TrimSpace(query.Get("page_token")); token != "" {
		cursor, err := decodeListCursor(token)
		if err != nil || cursor.Filter != result.Filter || cursor.Sort != result.Sort || cursor.Desc != result.Desc || cursor.Fields != strings.Join(result.Fields, ",") {
			writeAPIError(w, http.StatusBadRequest, "invalid_page_token", "page_token is invalid for this filter or sort order")
			return listQuery{}, false
		}
		result.Offset = cursor.Offset
		result.After = cursor.After
	}
	return result, true
}

func pageSlice[T any](rows []T, query listQuery) ([]T, int, string) {
	total := len(rows)
	if query.Offset >= total {
		return []T{}, total, ""
	}
	end := query.Offset + query.PageSize
	if end > total {
		end = total
	}
	next := ""
	if end < total {
		next = encodeListCursor(end, query)
	}
	return rows[query.Offset:end], total, next
}

func encodeListCursor(offset int, query listQuery) string {
	payload, _ := json.Marshal(listCursor{Version: 1, Offset: offset, Filter: query.Filter, Sort: query.Sort, Desc: query.Desc, Fields: strings.Join(query.Fields, ",")})
	return base64.RawURLEncoding.EncodeToString(payload)
}

func encodeKeysetListCursor(after string, query listQuery) string {
	payload, _ := json.Marshal(listCursor{Version: 2, Filter: query.Filter, Sort: query.Sort, Desc: query.Desc, Fields: strings.Join(query.Fields, ","), After: after})
	return base64.RawURLEncoding.EncodeToString(payload)
}

func parseFieldMask(w http.ResponseWriter, value string, allowed map[string]struct{}) ([]string, bool) {
	if strings.TrimSpace(value) == "" {
		return nil, true
	}
	seen := map[string]struct{}{}
	fields := make([]string, 0)
	for _, field := range strings.Split(value, ",") {
		field = strings.ToLower(strings.TrimSpace(field))
		if field == "" {
			continue
		}
		if _, ok := allowed[field]; !ok {
			writeAPIError(w, http.StatusBadRequest, "invalid_field_mask", "fields contains an unsupported field")
			return nil, false
		}
		if _, ok := seen[field]; ok {
			continue
		}
		seen[field] = struct{}{}
		fields = append(fields, field)
	}
	sort.Strings(fields)
	return fields, true
}

func (q listQuery) context(parent context.Context) (context.Context, context.CancelFunc) {
	if q.Timeout <= 0 {
		return parent, func() {}
	}
	return context.WithTimeout(parent, q.Timeout)
}

func decodeListCursor(token string) (listCursor, error) {
	payload, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return listCursor{}, err
	}
	var cursor listCursor
	if err := json.Unmarshal(payload, &cursor); err != nil {
		return listCursor{}, err
	}
	if cursor.Version != 1 && cursor.Version != 2 || cursor.Version == 1 && cursor.Offset < 1 || cursor.Version == 2 && cursor.After == "" || strings.TrimSpace(cursor.Sort) == "" {
		return listCursor{}, fmt.Errorf("cursor is incomplete")
	}
	return cursor, nil
}

func sortStrings(values []string, desc bool) {
	sort.Strings(values)
	if desc {
		for left, right := 0, len(values)-1; left < right; left, right = left+1, right-1 {
			values[left], values[right] = values[right], values[left]
		}
	}
}

func fieldSet(fields ...string) map[string]struct{} {
	result := make(map[string]struct{}, len(fields))
	for _, field := range fields {
		result[field] = struct{}{}
	}
	return result
}
