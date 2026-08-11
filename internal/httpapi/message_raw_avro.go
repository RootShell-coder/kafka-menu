package httpapi

import (
	"context"
	"encoding/base64"
	"fmt"
	"net/http"
	"regexp"
	"strconv"
	"strings"

	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
)

const maxRawAvroTopicPatternBytes = 256

type rawAvroSchemaSelection struct {
	subject string
	version int
}

type rawAvroDecodeRequest struct {
	topicPattern *regexp.Regexp
	key          *rawAvroSchemaSelection
	value        *rawAvroSchemaSelection
}

func parseRawAvroDecodeRequest(w http.ResponseWriter, r *http.Request) (rawAvroDecodeRequest, bool) {
	query := r.URL.Query()
	pattern := strings.TrimSpace(query.Get("raw_avro_topic_pattern"))
	key, keyOK := parseRawAvroSelection(w, query.Get("raw_key_subject"), query.Get("raw_key_version"), "key")
	value, valueOK := parseRawAvroSelection(w, query.Get("raw_value_subject"), query.Get("raw_value_version"), "value")
	if !keyOK || !valueOK {
		return rawAvroDecodeRequest{}, false
	}
	if key == nil && value == nil {
		return rawAvroDecodeRequest{}, true
	}
	if pattern == "" || len(pattern) > maxRawAvroTopicPatternBytes {
		writeAPIError(w, http.StatusBadRequest, "invalid_messages_request", "raw Avro topic pattern is required and must not exceed 256 bytes")
		return rawAvroDecodeRequest{}, false
	}
	compiled, err := regexp.Compile(pattern)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_messages_request", "raw Avro topic pattern is invalid")
		return rawAvroDecodeRequest{}, false
	}
	return rawAvroDecodeRequest{topicPattern: compiled, key: key, value: value}, true
}

func parseRawAvroSelection(w http.ResponseWriter, subject, versionText, field string) (*rawAvroSchemaSelection, bool) {
	subject = strings.TrimSpace(subject)
	versionText = strings.TrimSpace(versionText)
	if subject == "" && versionText == "" {
		return nil, true
	}
	version, err := strconv.Atoi(versionText)
	if subject == "" || err != nil || version <= 0 {
		writeAPIError(w, http.StatusBadRequest, "invalid_messages_request", fmt.Sprintf("raw Avro %s subject and positive version must be provided together", field))
		return nil, false
	}
	return &rawAvroSchemaSelection{subject: subject, version: version}, true
}

func (s Server) enrichRawAvroMessages(ctx context.Context, topic string, request rawAvroDecodeRequest, rows []MessageRow) {
	if request.topicPattern == nil || !request.topicPattern.MatchString(topic) {
		return
	}
	cache := make(map[rawAvroSchemaSelection]schemaregistry.Schema)
	load := func(selection *rawAvroSchemaSelection) (schemaregistry.Schema, error) {
		if selection == nil {
			return schemaregistry.Schema{}, nil
		}
		if schema, found := cache[*selection]; found {
			return schema, nil
		}
		if s.schema == nil || strings.TrimSpace(s.activeCluster(ctx).SchemaRegistryURL) == "" {
			return schemaregistry.Schema{}, fmt.Errorf("Schema Registry is not configured")
		}
		schema, err := s.schema.GetSchema(ctx, s.schemaConfig(ctx), selection.subject, selection.version)
		if err == nil {
			cache[*selection] = schema
		}
		return schema, err
	}
	for index := range rows {
		enrichRawAvroField(load, request.key, rows[index].KeyPresent, rows[index].KeyBase64, &rows[index].KeyText, &rows[index].KeyDecodeError, &rows[index].KeyEncodingHint, &rows[index].KeySchemaID, &rows[index].KeySchemaType, &rows[index].KeySchemaVersions)
		enrichRawAvroField(load, request.value, rows[index].ValuePresent, rows[index].ValueBase64, &rows[index].ValueText, &rows[index].ValueDecodeError, &rows[index].ValueEncodingHint, &rows[index].ValueSchemaID, &rows[index].ValueSchemaType, &rows[index].ValueSchemaVersions)
	}
}

func enrichRawAvroField(load func(*rawAvroSchemaSelection) (schemaregistry.Schema, error), selection *rawAvroSchemaSelection, present bool, sourceBase64 string, decoded, decodeError, encodingHint *string, schemaID **int, schemaType *string, versions *[]MessageSchemaVersionRow) {
	if selection == nil || !present || *schemaID != nil {
		return
	}
	schema, err := load(selection)
	if err != nil {
		*decodeError = "load raw Avro schema: " + err.Error()
		return
	}
	if !strings.EqualFold(schema.SchemaType, "AVRO") {
		*decodeError = fmt.Sprintf("selected schema type is %s, not AVRO", schema.SchemaType)
		return
	}
	payload, err := base64.StdEncoding.DecodeString(sourceBase64)
	if err != nil {
		*decodeError = "decode source Base64: " + err.Error()
		return
	}
	*decoded, *decodeError = decodeAvroPayload(payload, schema.Schema)
	*encodingHint, *schemaType = "raw-avro", "AVRO"
	*versions = []MessageSchemaVersionRow{{Subject: selection.subject, Version: selection.version}}
	if schema.ID > 0 {
		id := schema.ID
		*schemaID = &id
	}
}
