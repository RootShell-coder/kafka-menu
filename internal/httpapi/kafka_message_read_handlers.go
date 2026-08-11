package httpapi

import (
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/access"
)

func (s Server) handleMessages(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost {
		s.handleProduceMessage(w, r)
		return
	}
	if !allowReadMethod(w, r) {
		return
	}
	response := MessagesResponse{ServerTime: time.Now().UTC()}
	if !s.requireKafka(w, &response.ErrorMessage) {
		writeJSON(w, http.StatusOK, response)
		return
	}
	request, ok := parseReadMessagesRequest(w, r)
	if !ok {
		return
	}
	decodeMode, ok := parseMessageDecodeMode(w, r)
	if !ok {
		return
	}
	rawAvro, ok := parseRawAvroDecodeRequest(w, r)
	if !ok {
		return
	}
	serverFilter, ok := parseMessageServerFilter(w, r)
	if !ok {
		return
	}
	unmask := r.URL.Query().Get("unmask") == "true"
	var masking compiledMessageMasking
	if unmask {
		if !s.requireKafkaTargetAccess(w, r, access.CapabilityMessageUnmask, access.Target{Topic: request.Topic}) {
			return
		}
	} else {
		var err error
		masking, err = s.loadMessageMasking(r.Context())
		if err != nil {
			response.ErrorMessage = "message masking policy is unavailable"
			writeJSON(w, http.StatusOK, response)
			return
		}
	}
	messages, err := s.kafka.ReadMessages(r.Context(), s.activeCluster(r.Context()).Kafka, request)
	if err != nil {
		response.ErrorMessage = err.Error()
		writeJSON(w, http.StatusOK, response)
		return
	}
	response.Messages = messageRows(messages, decodeMode)
	s.enrichMessageSchemaMetadata(r.Context(), response.Messages)
	s.enrichRawAvroMessages(r.Context(), request.Topic, rawAvro, response.Messages)
	if unmask {
		if err := s.recordMessageUnmaskAudit(r, request.Topic, request.Partition, request.Limit); err != nil {
			response.Messages = nil
			response.ErrorMessage = fmt.Sprintf("audit unmasked message access: %v", err)
			writeJSON(w, http.StatusOK, response)
			return
		}
	} else {
		masking.apply(response.Messages)
	}
	// Filtering must only see the payload representation the caller is allowed
	// to read. Otherwise a filter becomes an oracle for masked field values.
	response.Messages = filterMessageRows(response.Messages, serverFilter)
	response.Total = len(response.Messages)
	writeJSON(w, http.StatusOK, response)
}

func parseMessageDecodeMode(w http.ResponseWriter, r *http.Request) (messageDecodeMode, bool) {
	mode := messageDecodeMode(strings.ToLower(strings.TrimSpace(r.URL.Query().Get("decode"))))
	if mode == "" {
		mode = messageDecodeBase64
	}
	switch mode {
	case messageDecodeBase64, messageDecodeUTF8, messageDecodeJSON:
		return mode, true
	default:
		writeAPIError(w, http.StatusBadRequest, "invalid_messages_request", "decode must be base64, utf8 or json")
		return "", false
	}
}
