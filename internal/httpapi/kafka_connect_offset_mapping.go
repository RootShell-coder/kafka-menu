package httpapi

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"

	"github.com/RootShell-coder/kafka-menu/internal/kafkaconnect"
)

const (
	maxConnectOffsetFields     = 100
	maxConnectOffsetFieldName  = 256
	maxConnectOffsetFieldValue = 64 * 1024
	maxConnectOffsetJSONDepth  = 16
)

type connectOffsetRow struct {
	Partition []connectOffsetField `json:"partition"`
	Offset    []connectOffsetField `json:"offset"`
}

type connectOffsetField struct {
	Name  string `json:"name"`
	Type  string `json:"type"`
	Value string `json:"value"`
}

func decodeConnectOffsetRows(rows []connectOffsetRow) ([]kafkaconnect.ConnectorOffset, error) {
	if len(rows) > 500 {
		return nil, fmt.Errorf("connector offset count exceeds 500")
	}
	offsets := make([]kafkaconnect.ConnectorOffset, 0, len(rows))
	for index, row := range rows {
		partition, err := decodeConnectOffsetFields(row.Partition)
		if err != nil {
			return nil, fmt.Errorf("offset %d partition: %w", index+1, err)
		}
		offset, err := decodeConnectOffsetFields(row.Offset)
		if err != nil {
			return nil, fmt.Errorf("offset %d value: %w", index+1, err)
		}
		offsets = append(offsets, kafkaconnect.ConnectorOffset{Partition: partition, Offset: offset})
	}
	return offsets, nil
}

func decodeConnectOffsetFields(fields []connectOffsetField) (map[string]any, error) {
	if len(fields) > maxConnectOffsetFields {
		return nil, fmt.Errorf("field count exceeds %d", maxConnectOffsetFields)
	}
	result := make(map[string]any, len(fields))
	for _, field := range fields {
		name := strings.TrimSpace(field.Name)
		if name == "" || len(name) > maxConnectOffsetFieldName {
			return nil, fmt.Errorf("field name must contain 1 to %d bytes", maxConnectOffsetFieldName)
		}
		if _, exists := result[name]; exists {
			return nil, fmt.Errorf("field %q is duplicated", name)
		}
		value, err := decodeConnectOffsetFieldValue(field)
		if err != nil {
			return nil, fmt.Errorf("field %q: %w", name, err)
		}
		result[name] = value
	}
	return result, nil
}

func decodeConnectOffsetFieldValue(field connectOffsetField) (any, error) {
	if len(field.Value) > maxConnectOffsetFieldValue {
		return nil, fmt.Errorf("value exceeds %d bytes", maxConnectOffsetFieldValue)
	}
	switch strings.ToLower(strings.TrimSpace(field.Type)) {
	case "string":
		return field.Value, nil
	case "number":
		value, err := decodeConnectOffsetJSON(field.Value)
		if err != nil {
			return nil, fmt.Errorf("invalid number")
		}
		if number, ok := value.(json.Number); ok {
			return number, nil
		}
		return nil, fmt.Errorf("invalid number")
	case "boolean":
		value, err := strconv.ParseBool(strings.TrimSpace(field.Value))
		if err != nil {
			return nil, fmt.Errorf("boolean must be true or false")
		}
		return value, nil
	case "null":
		if value := strings.TrimSpace(field.Value); value != "" && value != "null" {
			return nil, fmt.Errorf("null value must be empty")
		}
		return nil, nil
	case "json":
		value, err := decodeConnectOffsetJSON(field.Value)
		if err != nil {
			return nil, fmt.Errorf("invalid JSON value")
		}
		switch value.(type) {
		case map[string]any, []any:
			if connectOffsetJSONDepth(value) > maxConnectOffsetJSONDepth {
				return nil, fmt.Errorf("JSON nesting exceeds %d", maxConnectOffsetJSONDepth)
			}
			return value, nil
		default:
			return nil, fmt.Errorf("JSON value must be an object or array")
		}
	default:
		return nil, fmt.Errorf("type must be string, number, boolean, null or json")
	}
}

func decodeConnectOffsetJSON(value string) (any, error) {
	decoder := json.NewDecoder(strings.NewReader(value))
	decoder.UseNumber()
	var decoded any
	if err := decoder.Decode(&decoded); err != nil {
		return nil, err
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return nil, fmt.Errorf("trailing JSON content")
	}
	return decoded, nil
}

func connectOffsetJSONDepth(value any) int {
	maxDepth := 1
	switch typed := value.(type) {
	case map[string]any:
		for _, child := range typed {
			if depth := 1 + connectOffsetJSONDepth(child); depth > maxDepth {
				maxDepth = depth
			}
		}
	case []any:
		for _, child := range typed {
			if depth := 1 + connectOffsetJSONDepth(child); depth > maxDepth {
				maxDepth = depth
			}
		}
	}
	return maxDepth
}

func encodeConnectOffsetRows(offsets []kafkaconnect.ConnectorOffset) []connectOffsetRow {
	rows := make([]connectOffsetRow, 0, len(offsets))
	for _, offset := range offsets {
		rows = append(rows, connectOffsetRow{
			Partition: encodeConnectOffsetFields(offset.Partition),
			Offset:    encodeConnectOffsetFields(offset.Offset),
		})
	}
	return rows
}

func encodeConnectOffsetFields(values map[string]any) []connectOffsetField {
	names := make([]string, 0, len(values))
	for name := range values {
		names = append(names, name)
	}
	sort.Strings(names)
	fields := make([]connectOffsetField, 0, len(names))
	for _, name := range names {
		fieldType, value := encodeConnectOffsetFieldValue(values[name])
		fields = append(fields, connectOffsetField{Name: name, Type: fieldType, Value: value})
	}
	return fields
}

func encodeConnectOffsetFieldValue(value any) (string, string) {
	switch typed := value.(type) {
	case nil:
		return "null", ""
	case string:
		return "string", typed
	case bool:
		return "boolean", strconv.FormatBool(typed)
	case json.Number:
		return "number", typed.String()
	case float64:
		if math.IsNaN(typed) || math.IsInf(typed, 0) {
			return "string", fmt.Sprint(typed)
		}
		return "number", strconv.FormatFloat(typed, 'g', -1, 64)
	case float32:
		return "number", strconv.FormatFloat(float64(typed), 'g', -1, 32)
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return "number", fmt.Sprint(typed)
	default:
		payload, err := json.Marshal(typed)
		if err != nil || !json.Valid(payload) {
			return "string", fmt.Sprint(typed)
		}
		var compact bytes.Buffer
		if json.Compact(&compact, payload) != nil {
			return "string", fmt.Sprint(typed)
		}
		return "json", compact.String()
	}
}
