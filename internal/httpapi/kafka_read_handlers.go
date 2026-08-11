package httpapi

import (
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

func (s Server) requireKafka(_ http.ResponseWriter, errorMessage *string) bool {
	if s.kafka != nil {
		return true
	}
	*errorMessage = "kafka metadata service is not configured"
	return false
}

func pathValue(w http.ResponseWriter, r *http.Request, prefix, requiredMessage string) (string, bool) {
	value, err := url.PathUnescape(strings.TrimPrefix(r.URL.Path, prefix))
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_path", "invalid path value")
		return "", false
	}
	value = strings.Trim(value, "/")
	if strings.TrimSpace(value) == "" {
		writeAPIError(w, http.StatusBadRequest, "invalid_path", requiredMessage)
		return "", false
	}
	return value, true
}

func parseReadMessagesRequest(w http.ResponseWriter, r *http.Request) (kafka.ReadMessagesRequest, bool) {
	query := r.URL.Query()
	topic := strings.TrimSpace(query.Get("topic"))
	if topic == "" {
		writeAPIError(w, http.StatusBadRequest, "invalid_messages_request", "topic query parameter is required")
		return kafka.ReadMessagesRequest{}, false
	}
	partition, ok := parseInt32Query(w, query, "partition", 0)
	if !ok {
		return kafka.ReadMessagesRequest{}, false
	}
	limit, ok := parseIntQuery(w, query, "limit", 50)
	if !ok {
		return kafka.ReadMessagesRequest{}, false
	}
	maxBytes, ok := parseIntQuery(w, query, "max_bytes", 1024*1024)
	if !ok {
		return kafka.ReadMessagesRequest{}, false
	}
	offset, ok := parseInt64Query(w, query, "offset", 0)
	if !ok {
		return kafka.ReadMessagesRequest{}, false
	}
	request := kafka.ReadMessagesRequest{
		Topic:     topic,
		Partition: partition,
		Start:     kafka.MessageReadStart(strings.TrimSpace(query.Get("start"))),
		Offset:    offset,
		Limit:     limit,
		MaxBytes:  maxBytes,
	}
	if request.Start == "" {
		request.Start = kafka.MessageReadFromOffset
	}
	if timestamp := strings.TrimSpace(query.Get("timestamp")); timestamp != "" {
		parsed, err := time.Parse(time.RFC3339Nano, timestamp)
		if err != nil {
			writeAPIError(w, http.StatusBadRequest, "invalid_messages_request", "timestamp must be RFC3339")
			return kafka.ReadMessagesRequest{}, false
		}
		request.Timestamp = parsed
	}
	return request, true
}

func parseIntQuery(w http.ResponseWriter, query url.Values, key string, fallback int) (int, bool) {
	value := strings.TrimSpace(query.Get(key))
	if value == "" {
		return fallback, true
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_query", key+" must be an integer")
		return 0, false
	}
	return parsed, true
}

func parseInt32Query(w http.ResponseWriter, query url.Values, key string, fallback int32) (int32, bool) {
	parsed, ok := parseIntQuery(w, query, key, int(fallback))
	return int32(parsed), ok
}

func parseInt64Query(w http.ResponseWriter, query url.Values, key string, fallback int64) (int64, bool) {
	value := strings.TrimSpace(query.Get(key))
	if value == "" {
		return fallback, true
	}
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_query", key+" must be an integer")
		return 0, false
	}
	return parsed, true
}
