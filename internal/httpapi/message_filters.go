package httpapi

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	maxMessageFilterBytes   = 256
	maxMessageJSONPathDepth = 16
)

type messageServerFilter struct {
	keyContains         string
	headerName          string
	headerValueContains string
	jsonField           string
	jsonPath            []string
	jsonValueContains   string
}

func parseMessageServerFilter(w http.ResponseWriter, r *http.Request) (messageServerFilter, bool) {
	query := r.URL.Query()
	filter := messageServerFilter{
		keyContains: strings.TrimSpace(query.Get("filter_key")), headerName: strings.TrimSpace(query.Get("filter_header")),
		headerValueContains: strings.TrimSpace(query.Get("filter_header_value")), jsonField: strings.TrimSpace(query.Get("filter_json_field")),
		jsonValueContains: strings.TrimSpace(query.Get("filter_json_value")),
	}
	path := strings.TrimSpace(query.Get("filter_json_path"))
	for _, value := range []string{filter.keyContains, filter.headerName, filter.headerValueContains, path, filter.jsonValueContains} {
		if len(value) > maxMessageFilterBytes {
			writeAPIError(w, http.StatusBadRequest, "invalid_messages_request", "message filters are limited to 256 bytes")
			return messageServerFilter{}, false
		}
	}
	if filter.headerValueContains != "" && filter.headerName == "" {
		writeAPIError(w, http.StatusBadRequest, "invalid_messages_request", "filter_header is required with filter_header_value")
		return messageServerFilter{}, false
	}
	if path != "" {
		if filter.jsonField == "" {
			filter.jsonField = "value"
		}
		if filter.jsonField != "key" && filter.jsonField != "value" {
			writeAPIError(w, http.StatusBadRequest, "invalid_messages_request", "filter_json_field must be key or value")
			return messageServerFilter{}, false
		}
		filter.jsonPath = parseMessageJSONPath(path)
		if len(filter.jsonPath) == 0 || len(filter.jsonPath) > maxMessageJSONPathDepth {
			writeAPIError(w, http.StatusBadRequest, "invalid_messages_request", "JSON path must contain 1 to 16 dot-separated fields or array indexes")
			return messageServerFilter{}, false
		}
	} else if filter.jsonValueContains != "" || filter.jsonField != "" {
		writeAPIError(w, http.StatusBadRequest, "invalid_messages_request", "filter_json_path is required for a JSON field filter")
		return messageServerFilter{}, false
	}
	return filter, true
}

func parseMessageJSONPath(value string) []string {
	value = strings.TrimPrefix(strings.TrimSpace(value), "$")
	value = strings.TrimPrefix(value, ".")
	if value == "" {
		return nil
	}
	parts := strings.Split(value, ".")
	for _, part := range parts {
		if part == "" {
			return nil
		}
	}
	return parts
}

func filterMessageRows(rows []MessageRow, filter messageServerFilter) []MessageRow {
	filtered := make([]MessageRow, 0, len(rows))
	for _, row := range rows {
		if messageMatchesFilter(row, filter) {
			filtered = append(filtered, row)
		}
	}
	return filtered
}

func messageMatchesFilter(row MessageRow, filter messageServerFilter) bool {
	if filter.keyContains != "" && !containsFold(messagePayloadText(row.KeyText, row.KeyBase64), filter.keyContains) {
		return false
	}
	if filter.headerName != "" && !messageHeaderMatches(row.Headers, filter) {
		return false
	}
	if len(filter.jsonPath) > 0 {
		text, ok := messageJSONText(row, filter.jsonField)
		if !ok {
			return false
		}
		var value any
		if json.Unmarshal([]byte(text), &value) != nil {
			return false
		}
		value, ok = messageJSONPathValue(value, filter.jsonPath)
		if !ok || !containsFold(formatMessageJSONValue(value), filter.jsonValueContains) {
			return false
		}
	}
	return true
}

func messageHeaderMatches(headers []MessageHeaderRow, filter messageServerFilter) bool {
	for _, header := range headers {
		if header.Key == filter.headerName && (filter.headerValueContains == "" || containsFold(messagePayloadText(header.ValueText, header.ValueBase64), filter.headerValueContains)) {
			return true
		}
	}
	return false
}

func messageJSONText(row MessageRow, field string) (string, bool) {
	if field == "key" {
		value := messagePayloadText(row.KeyText, row.KeyBase64)
		return value, json.Valid([]byte(value))
	}
	value := messagePayloadText(row.ValueText, row.ValueBase64)
	return value, json.Valid([]byte(value))
}

func messagePayloadText(decoded, encoded string) string {
	if decoded != "" {
		return decoded
	}
	value, err := base64.StdEncoding.DecodeString(encoded)
	if err == nil && utf8.Valid(value) {
		return string(value)
	}
	return encoded
}

func messageJSONPathValue(value any, path []string) (any, bool) {
	for _, part := range path {
		switch current := value.(type) {
		case map[string]any:
			value, _ = current[part]
			if value == nil {
				_, found := current[part]
				if !found {
					return nil, false
				}
			}
		case []any:
			index, err := strconv.Atoi(part)
			if err != nil || index < 0 || index >= len(current) {
				return nil, false
			}
			value = current[index]
		default:
			return nil, false
		}
	}
	return value, true
}

func formatMessageJSONValue(value any) string {
	if text, ok := value.(string); ok {
		return text
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return fmt.Sprint(value)
	}
	return string(encoded)
}

func containsFold(value, fragment string) bool {
	return strings.Contains(strings.ToLower(value), strings.ToLower(fragment))
}
