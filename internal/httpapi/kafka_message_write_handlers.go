package httpapi

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

const produceRequestBodyLimit = 16 << 20

type produceAuditDetails struct {
	Topics       []string `json:"topics"`
	MessageCount int      `json:"message_count"`
	PayloadBytes int      `json:"payload_bytes"`
	Partitions   []int32  `json:"partitions,omitempty"`
	HeaderKeys   []string `json:"header_keys,omitempty"`
	Status       string   `json:"status,omitempty"`
}

func (s Server) handleProduceMessage(w http.ResponseWriter, r *http.Request) {
	if s.audit == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "audit_unavailable", "audit storage is required for Kafka mutations")
		return
	}
	var request ProduceMessageRequest
	if !readJSONLimit(w, r, &request, produceRequestBodyLimit) {
		return
	}
	message, err := kafkaProduceMessageRequest(request)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_produce_request", err.Error())
		return
	}
	if !s.requireKafkaTargetAccess(w, r, access.CapabilityMessageProduce, access.Target{Topic: message.Topic}) {
		return
	}
	if s.reassignmentOperations == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "operation_storage_unavailable", "durable operation storage is required for Kafka mutations")
		return
	}
	key, ok := idempotencyKey(w, r)
	if !ok {
		return
	}
	details := produceAudit([]kafka.ProduceMessageRequest{message})
	if err := s.recordProduceAudit(r, "message.produce.intent", details, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation intent failed")
		return
	}
	record, result, created, operationErr := s.reassignmentOperations.SubmitProduceMessage(r.Context(), s.operationIdentity(r, key), message)
	details.Status = string(result.Operation.Status)
	if operationErr != nil {
		_ = s.recordProduceAudit(r, "message.produce.result", details, false, sanitizedOperationError(operationErr))
	} else if err := s.recordProduceAudit(r, "message.produce.result", details, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation result failed")
		return
	}
	response := ProduceMessageResponse{Result: operationResponse(result.Operation), Partition: result.Partition, Offset: result.Offset}
	response.Result.OperationID = record.ID
	response.Result.Duplicate = !created
	writeJSON(w, http.StatusOK, response)
}

func (s Server) handleMessageBatch(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}
	if s.audit == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "audit_unavailable", "audit storage is required for Kafka mutations")
		return
	}
	var request ProduceMessageBatchRequest
	if !readJSONLimit(w, r, &request, produceRequestBodyLimit) {
		return
	}
	messages := make([]kafka.ProduceMessageRequest, 0, len(request.Messages))
	for index, input := range request.Messages {
		message, err := kafkaProduceMessageRequest(input)
		if err != nil {
			writeAPIError(w, http.StatusBadRequest, "invalid_produce_request", fmt.Sprintf("message %d: %v", index+1, err))
			return
		}
		messages = append(messages, message)
	}
	for _, message := range messages {
		if !s.requireKafkaTargetAccess(w, r, access.CapabilityMessageProduce, access.Target{Topic: message.Topic}) {
			return
		}
	}
	if s.reassignmentOperations == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "operation_storage_unavailable", "durable operation storage is required for Kafka mutations")
		return
	}
	key, ok := idempotencyKey(w, r)
	if !ok {
		return
	}
	details := produceAudit(messages)
	if err := s.recordProduceAudit(r, "message.produce_batch.intent", details, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation intent failed")
		return
	}
	record, result, created, operationErr := s.reassignmentOperations.SubmitProduceMessageBatch(r.Context(), s.operationIdentity(r, key), kafka.ProduceMessageBatchRequest{Messages: messages})
	details.Status = string(result.Operation.Status)
	if operationErr != nil {
		_ = s.recordProduceAudit(r, "message.produce_batch.result", details, false, sanitizedOperationError(operationErr))
	} else if err := s.recordProduceAudit(r, "message.produce_batch.result", details, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation result failed")
		return
	}
	response := ProduceMessageBatchResponse{Result: operationResponse(result.Operation), Messages: make([]ProducedMessageResult, 0, len(result.Messages))}
	response.Result.OperationID = record.ID
	response.Result.Duplicate = !created
	for _, message := range result.Messages {
		response.Messages = append(response.Messages, ProducedMessageResult{Partition: message.Partition, Offset: message.Offset})
	}
	writeJSON(w, http.StatusOK, response)
}

func kafkaProduceMessageRequest(request ProduceMessageRequest) (kafka.ProduceMessageRequest, error) {
	key, err := decodeProduceBytes("key_base64", request.KeyBase64)
	if err != nil {
		return kafka.ProduceMessageRequest{}, err
	}
	value, err := decodeProduceBytes("value_base64", request.ValueBase64)
	if err != nil {
		return kafka.ProduceMessageRequest{}, err
	}
	headers := make(map[string][]byte, len(request.Headers))
	for _, header := range request.Headers {
		name := strings.TrimSpace(header.Key)
		if name == "" {
			return kafka.ProduceMessageRequest{}, fmt.Errorf("header key is required")
		}
		if _, exists := headers[name]; exists {
			return kafka.ProduceMessageRequest{}, fmt.Errorf("header key %q is duplicated", name)
		}
		headerValue, err := decodeProduceBytes("header value_base64", header.ValueBase64)
		if err != nil {
			return kafka.ProduceMessageRequest{}, err
		}
		headers[name] = headerValue
	}
	partition := int32(-1)
	if request.Partition != nil {
		partition = *request.Partition
	}
	var timestamp time.Time
	if strings.TrimSpace(request.Timestamp) != "" {
		timestamp, err = time.Parse(time.RFC3339Nano, request.Timestamp)
		if err != nil {
			return kafka.ProduceMessageRequest{}, fmt.Errorf("timestamp must be RFC3339")
		}
	}
	return kafka.ProduceMessageRequest{Topic: strings.TrimSpace(request.Topic), Key: key, Value: value, Headers: headers, Partition: partition, Timestamp: timestamp}, nil
}

func decodeProduceBytes(field, value string) ([]byte, error) {
	if value == "" {
		return nil, nil
	}
	decoded, err := base64.StdEncoding.DecodeString(value)
	if err != nil {
		return nil, fmt.Errorf("%s must contain standard base64", field)
	}
	return decoded, nil
}

func produceAudit(messages []kafka.ProduceMessageRequest) produceAuditDetails {
	topicSet := map[string]struct{}{}
	headerSet := map[string]struct{}{}
	partitionSet := map[int32]struct{}{}
	details := produceAuditDetails{MessageCount: len(messages)}
	for _, message := range messages {
		topicSet[message.Topic] = struct{}{}
		details.PayloadBytes += len(message.Key) + len(message.Value)
		if message.Partition >= 0 {
			partitionSet[message.Partition] = struct{}{}
		}
		for key, value := range message.Headers {
			headerSet[key] = struct{}{}
			details.PayloadBytes += len(key) + len(value)
		}
	}
	for topic := range topicSet {
		details.Topics = append(details.Topics, topic)
	}
	for key := range headerSet {
		details.HeaderKeys = append(details.HeaderKeys, key)
	}
	for partition := range partitionSet {
		details.Partitions = append(details.Partitions, partition)
	}
	sort.Strings(details.Topics)
	sort.Strings(details.HeaderKeys)
	sort.Slice(details.Partitions, func(i, j int) bool { return details.Partitions[i] < details.Partitions[j] })
	return details
}

func (s Server) recordProduceAudit(r *http.Request, operation string, details produceAuditDetails, success bool, errorMessage string) error {
	body, _ := json.Marshal(details)
	cluster := s.activeCluster(r.Context()).Kafka
	event := s.newAuditEvent(r, s.currentPrincipal(r), access.CapabilityMessageProduce, access.Target{ClusterID: cluster.ID})
	event.ClusterID = cluster.ID
	event.ClusterName = cluster.Name
	event.Operation = operation
	event.TargetType = "topic"
	event.TargetName = strings.Join(details.Topics, ",")
	event.RequestJSON = string(body)
	event.Success = success
	event.ErrorMessage = errorMessage
	_, err := s.audit.RecordAuditEvent(r.Context(), event)
	return err
}
