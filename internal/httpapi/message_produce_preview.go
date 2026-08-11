package httpapi

import (
	"encoding/base64"
	"fmt"
	"net/http"
	"strings"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
)

const maxProducePreviewMessages = 100

type ProduceSchemaSelection struct {
	Subject string `json:"subject"`
	Version int    `json:"version"`
}

type ProducePreviewRequest struct {
	Messages    []ProduceMessageRequest `json:"messages"`
	KeySchema   *ProduceSchemaSelection `json:"key_schema,omitempty"`
	ValueSchema *ProduceSchemaSelection `json:"value_schema,omitempty"`
}

type ProducePreviewResponse struct {
	Messages []ProduceMessageRequest `json:"messages"`
	Records  []ProducePreviewRecord  `json:"records"`
}

type ProducePreviewRecord struct {
	Topic         string `json:"topic"`
	Partition     *int32 `json:"partition,omitempty"`
	KeyBytes      int    `json:"key_bytes"`
	ValueBytes    int    `json:"value_bytes"`
	HeaderCount   int    `json:"header_count"`
	KeySchemaID   *int   `json:"key_schema_id,omitempty"`
	ValueSchemaID *int   `json:"value_schema_id,omitempty"`
}

func (s Server) handleProducePreview(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}
	var request ProducePreviewRequest
	if !readJSONLimit(w, r, &request, produceRequestBodyLimit) {
		return
	}
	if len(request.Messages) < 1 || len(request.Messages) > maxProducePreviewMessages {
		writeAPIError(w, http.StatusBadRequest, "invalid_produce_preview", "preview must contain between 1 and 100 records")
		return
	}
	for _, message := range request.Messages {
		if !s.requireKafkaTargetAccess(w, r, access.CapabilityMessageProduce, access.Target{Topic: strings.TrimSpace(message.Topic)}) {
			return
		}
	}
	keySchema, keyReferences, err := s.loadProduceSchema(r, request.KeySchema)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_key_schema", err.Error())
		return
	}
	valueSchema, valueReferences, err := s.loadProduceSchema(r, request.ValueSchema)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_value_schema", err.Error())
		return
	}
	response := ProducePreviewResponse{Messages: make([]ProduceMessageRequest, 0, len(request.Messages)), Records: make([]ProducePreviewRecord, 0, len(request.Messages))}
	for index, input := range request.Messages {
		prepared, record, err := prepareProducePreviewMessage(r, input, keySchema, keyReferences, valueSchema, valueReferences)
		if err != nil {
			writeAPIError(w, http.StatusBadRequest, "invalid_produce_preview", fmt.Sprintf("record %d: %v", index+1, err))
			return
		}
		response.Messages = append(response.Messages, prepared)
		response.Records = append(response.Records, record)
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, response)
}

func (s Server) loadProduceSchema(r *http.Request, selection *ProduceSchemaSelection) (*schemaregistry.Schema, map[string]string, error) {
	if selection == nil {
		return nil, nil, nil
	}
	selection.Subject = strings.TrimSpace(selection.Subject)
	if selection.Subject == "" || selection.Version <= 0 {
		return nil, nil, fmt.Errorf("schema subject and positive version are required")
	}
	var unavailable string
	if !s.requireSchemaRegistry(r.Context(), &unavailable) {
		return nil, nil, fmt.Errorf("%s", unavailable)
	}
	schema, err := s.schema.GetSchema(r.Context(), s.schemaConfig(r.Context()), selection.Subject, selection.Version)
	if err != nil {
		return nil, nil, fmt.Errorf("load schema: %w", err)
	}
	if schema.ID <= 0 {
		return nil, nil, fmt.Errorf("schema registry returned an invalid global ID")
	}
	references, err := loadMessageSchemaReferences(r.Context(), s.schema, s.schemaConfig(r.Context()), schema)
	if err != nil {
		return nil, nil, err
	}
	return &schema, references, nil
}

func prepareProducePreviewMessage(r *http.Request, input ProduceMessageRequest, keySchema *schemaregistry.Schema, keyReferences map[string]string, valueSchema *schemaregistry.Schema, valueReferences map[string]string) (ProduceMessageRequest, ProducePreviewRecord, error) {
	message, err := kafkaProduceMessageRequest(input)
	if err != nil {
		return ProduceMessageRequest{}, ProducePreviewRecord{}, err
	}
	if strings.TrimSpace(message.Topic) == "" {
		return ProduceMessageRequest{}, ProducePreviewRecord{}, fmt.Errorf("topic is required")
	}
	if keySchema != nil && input.KeyBase64 != "" {
		message.Key, err = encodeConfluentPayload(r.Context(), message.Key, *keySchema, keyReferences)
		if err != nil {
			return ProduceMessageRequest{}, ProducePreviewRecord{}, fmt.Errorf("key: %w", err)
		}
		input.KeyBase64 = base64.StdEncoding.EncodeToString(message.Key)
	}
	if valueSchema != nil && input.ValueBase64 != "" {
		message.Value, err = encodeConfluentPayload(r.Context(), message.Value, *valueSchema, valueReferences)
		if err != nil {
			return ProduceMessageRequest{}, ProducePreviewRecord{}, fmt.Errorf("value: %w", err)
		}
		input.ValueBase64 = base64.StdEncoding.EncodeToString(message.Value)
	}
	record := ProducePreviewRecord{Topic: message.Topic, Partition: input.Partition, KeyBytes: len(message.Key), ValueBytes: len(message.Value), HeaderCount: len(message.Headers)}
	if keySchema != nil && input.KeyBase64 != "" {
		record.KeySchemaID = &keySchema.ID
	}
	if valueSchema != nil && input.ValueBase64 != "" {
		record.ValueSchemaID = &valueSchema.ID
	}
	return input, record, nil
}
