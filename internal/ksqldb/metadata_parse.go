package ksqldb

import (
	"encoding/json"
	"fmt"
	"strings"
)

func parseKSQLMetadataResponse(statement string, response []map[string]any) []Object {
	kind, arrayKey := ksqlStatementKind(statement)
	objects := make([]Object, 0)
	for _, block := range response {
		rows, ok := block[arrayKey].([]any)
		if !ok {
			continue
		}
		for _, row := range rows {
			values, ok := row.(map[string]any)
			if !ok {
				continue
			}
			objects = append(objects, Object{
				Kind: kind, Name: firstString(values, "name", "id", "queryId"),
				Topic:     firstString(values, "topic", "kafkaTopic", "sink", "sinkKafkaTopic"),
				KeyFormat: firstString(values, "keyFormat"), ValueFormat: firstString(values, "valueFormat"),
				Status:     firstString(values, "status", "queryType", "type"),
				Partitions: firstString(values, "partitions", "partitionCount"),
				Replicas:   firstString(values, "replicas", "replicaInfo", "replication"),
			})
		}
	}
	return objects
}

func parseKSQLSourceDescription(name string, response []map[string]any) Detail {
	detail := Detail{Title: name}
	for _, block := range response {
		description, ok := block["sourceDescription"].(map[string]any)
		if !ok {
			continue
		}
		detail.Rows = []Property{
			{Name: "Name", Value: firstString(description, "name")}, {Name: "Type", Value: firstString(description, "type")},
			{Name: "Kafka topic", Value: firstString(description, "topic", "kafkaTopic")},
			{Name: "Key format", Value: firstString(description, "keyFormat")}, {Name: "Value format", Value: firstString(description, "valueFormat")},
			{Name: "Partitions", Value: firstString(description, "partitions")}, {Name: "Replication", Value: firstString(description, "replication")},
		}
		detail.Text = sourceDescriptionText(description)
		return detail
	}
	return detail
}

func parseKSQLQueryDescription(id string, response []map[string]any) Detail {
	detail := Detail{Title: id}
	for _, block := range response {
		description, ok := block["queryDescription"].(map[string]any)
		if !ok {
			continue
		}
		detail.Rows = []Property{
			{Name: "Query ID", Value: firstString(description, "id", "queryId")}, {Name: "Type", Value: firstString(description, "queryType", "type")},
			{Name: "State", Value: firstString(description, "state", "status")}, {Name: "Sources", Value: firstListString(description, "sources")},
			{Name: "Sinks", Value: firstListString(description, "sinks")},
		}
		detail.Text = firstString(description, "statementText", "executionPlan", "topology")
		return detail
	}
	return detail
}

func parseKSQLQueryResult(response []map[string]any) (QueryResult, error) {
	result := QueryResult{}
	var err error
	result.Raw, err = json.Marshal(response)
	if err != nil {
		return QueryResult{}, fmt.Errorf("encode raw ksqlDB query response: %w", err)
	}
	maxColumns := 0
	for index, block := range response {
		if header, ok := block["header"].(map[string]any); ok {
			result.Columns = parseKSQLHeaderColumns(firstString(header, "schema"))
			continue
		}
		rawRow, exists := block["row"]
		if !exists {
			continue
		}
		row, ok := rawRow.(map[string]any)
		if !ok {
			return QueryResult{}, fmt.Errorf("malformed ksqlDB row %d: row must be an object", index)
		}
		rawColumns, ok := row["columns"].([]any)
		if !ok {
			return QueryResult{}, fmt.Errorf("malformed ksqlDB row %d: columns must be an array", index)
		}
		values := make([]any, 0, len(rawColumns))
		for _, value := range rawColumns {
			values = append(values, value)
		}
		if len(values) > maxColumns {
			maxColumns = len(values)
		}
		result.Rows = append(result.Rows, values)
	}
	if len(result.Columns) == 0 {
		result.Columns = make([]string, maxColumns)
		for idx := range result.Columns {
			result.Columns[idx] = fmt.Sprintf("Column %d", idx+1)
		}
	}
	for idx := range result.Rows {
		if len(result.Columns) > 0 && len(result.Rows[idx]) > len(result.Columns) {
			return QueryResult{}, fmt.Errorf("malformed ksqlDB row %d: got %d values for %d columns", idx, len(result.Rows[idx]), len(result.Columns))
		}
		for len(result.Rows[idx]) < len(result.Columns) {
			result.Rows[idx] = append(result.Rows[idx], nil)
		}
	}
	return result, nil
}

func parseKSQLHeaderColumns(schema string) []string {
	schema = strings.TrimSpace(schema)
	if schema == "" || schema == "-" {
		return nil
	}
	parts := strings.Split(schema, ",")
	columns := make([]string, 0, len(parts))
	for _, part := range parts {
		name := strings.TrimSpace(part)
		if idx := strings.Index(name, " "); idx >= 0 {
			name = name[:idx]
		}
		name = strings.Trim(name, "`\" ")
		if name != "" {
			columns = append(columns, name)
		}
	}
	return columns
}

func sourceDescriptionText(description map[string]any) string {
	lines := make([]string, 0)
	if statement := firstString(description, "statement"); statement != "-" {
		lines = append(lines, "Statement:", statement, "")
	}
	fields, ok := description["fields"].([]any)
	if !ok || len(fields) == 0 {
		return strings.Join(lines, "\n")
	}
	lines = append(lines, "Fields:")
	for _, field := range fields {
		if values, ok := field.(map[string]any); ok {
			lines = append(lines, fmt.Sprintf("- %s: %s", firstString(values, "name"), firstString(values, "schema", "type")))
		}
	}
	return strings.Join(lines, "\n")
}

func ksqlStatementKind(statement string) (string, string) {
	normalized := strings.ToUpper(strings.TrimSpace(statement))
	switch {
	case strings.HasPrefix(normalized, "SHOW STREAMS"):
		return "STREAM", "streams"
	case strings.HasPrefix(normalized, "SHOW TABLES"):
		return "TABLE", "tables"
	case strings.HasPrefix(normalized, "SHOW TOPICS"):
		return "TOPIC", "topics"
	case strings.HasPrefix(normalized, "SHOW QUERIES"):
		return "QUERY", "queries"
	default:
		return "UNKNOWN", "rows"
	}
}

func firstListString(values map[string]any, key string) string {
	raw, ok := values[key]
	if !ok || raw == nil {
		return "-"
	}
	items, ok := raw.([]any)
	if !ok {
		return firstString(values, key)
	}
	parts := make([]string, 0, len(items))
	for _, item := range items {
		if text := strings.TrimSpace(fmt.Sprint(item)); text != "" {
			parts = append(parts, text)
		}
	}
	if len(parts) == 0 {
		return "-"
	}
	return strings.Join(parts, ", ")
}

func firstString(values map[string]any, keys ...string) string {
	for _, key := range keys {
		value, ok := values[key]
		if !ok || value == nil {
			continue
		}
		switch typed := value.(type) {
		case string:
			if strings.TrimSpace(typed) != "" {
				return typed
			}
		case float64:
			return fmt.Sprintf("%.0f", typed)
		case bool:
			return fmt.Sprintf("%t", typed)
		default:
			if text := fmt.Sprint(typed); strings.TrimSpace(text) != "" {
				return text
			}
		}
	}
	return "-"
}
