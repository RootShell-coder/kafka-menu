package ksqldb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	maxQueryRows       = 500
	defaultQueryRows   = 100
	defaultQueryBytes  = 4 << 20
	maxQueryBytes      = 32 << 20
	defaultPushTimeout = 60 * time.Second
)

var (
	trailingLimitPattern = regexp.MustCompile(`(?i)\bLIMIT\s+(\d+)\s*;?\s*$`)
	objectPattern        = regexp.MustCompile(`(?i)\b(?:FROM|INTO|STREAM|TABLE|QUERY|TERMINATE)\s+([A-Za-z_][A-Za-z0-9_]*)`)
)

type StatementClass string

const (
	StatementMetadata  StatementClass = "metadata"
	StatementPullQuery StatementClass = "pull_query"
	StatementPushQuery StatementClass = "push_query"
	StatementDDL       StatementClass = "ddl"
	StatementDML       StatementClass = "dml"
	StatementTerminate StatementClass = "terminate"
)

type StatementAnalysis struct {
	Class     StatementClass
	Verb      string
	Objects   []string
	Dangerous bool
}

type QueryLimits struct {
	Rows  int
	Bytes int64
}

type QueryStats struct {
	Rows      int
	Bytes     int64
	Truncated bool
	Elapsed   time.Duration
}

type StreamItem struct {
	Sequence int
	Row      bool
	Payload  json.RawMessage
}

type StatementResult struct {
	Analysis StatementAnalysis
	Message  string
}

func AnalyzeStatement(sql string) (StatementAnalysis, error) {
	normalized, err := normalizeSingleStatement(sql)
	if err != nil {
		return StatementAnalysis{}, err
	}
	upper := strings.ToUpper(normalized)
	verb := upper
	if index := strings.IndexAny(verb, " \t\r\n"); index >= 0 {
		verb = verb[:index]
	}
	analysis := StatementAnalysis{Verb: verb, Objects: statementObjects(normalized)}
	switch verb {
	case "SHOW", "DESCRIBE", "EXPLAIN", "PRINT":
		analysis.Class = StatementMetadata
	case "SELECT":
		if strings.Contains(upper, "EMIT CHANGES") {
			analysis.Class = StatementPushQuery
		} else {
			analysis.Class = StatementPullQuery
		}
	case "CREATE", "ALTER":
		analysis.Class = StatementDDL
	case "DROP":
		analysis.Class = StatementDDL
		analysis.Dangerous = true
	case "INSERT", "SET", "UNSET":
		analysis.Class = StatementDML
	case "DELETE":
		analysis.Class = StatementDML
		analysis.Dangerous = true
	case "TERMINATE":
		analysis.Class = StatementTerminate
		analysis.Dangerous = true
	default:
		return StatementAnalysis{}, fmt.Errorf("unsupported ksqlDB statement %q", verb)
	}
	return analysis, nil
}

func (s Service) PullSQL(ctx context.Context, cfg Config, sql string, limits QueryLimits) (QueryResult, QueryStats, error) {
	started := time.Now()
	analysis, err := AnalyzeStatement(sql)
	if err != nil {
		return QueryResult{}, QueryStats{}, err
	}
	if analysis.Class != StatementPullQuery {
		return QueryResult{}, QueryStats{}, fmt.Errorf("pull query endpoint accepts SELECT statements without EMIT CHANGES")
	}
	limits, err = normalizeQueryLimits(limits)
	if err != nil {
		return QueryResult{}, QueryStats{}, err
	}
	statement := boundPullStatement(sql, limits.Rows+1)
	response, err := s.executeKSQLQueryLimited(ctx, cfg, statement, limits.Bytes)
	if err != nil {
		return QueryResult{}, QueryStats{}, err
	}
	result, err := parseKSQLQueryResult(response)
	if err != nil {
		return QueryResult{}, QueryStats{}, err
	}
	stats := QueryStats{Rows: len(result.Rows), Elapsed: time.Since(started)}
	if len(result.Rows) > limits.Rows {
		result.Rows = result.Rows[:limits.Rows]
		stats.Rows = limits.Rows
		stats.Truncated = true
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		return QueryResult{}, QueryStats{}, fmt.Errorf("encode query result: %w", err)
	}
	stats.Bytes = int64(len(encoded))
	return result, stats, nil
}

func (s Service) ExecuteStatement(ctx context.Context, cfg Config, sql string) (StatementResult, error) {
	analysis, err := AnalyzeStatement(sql)
	if err != nil {
		return StatementResult{}, err
	}
	if analysis.Class != StatementDDL && analysis.Class != StatementDML {
		return StatementResult{}, fmt.Errorf("execute endpoint accepts only DDL and DML statements")
	}
	response, err := s.executeKSQL(ctx, cfg, sql)
	if err != nil {
		return StatementResult{}, err
	}
	return StatementResult{Analysis: analysis, Message: statementResponseMessage(response)}, nil
}

func (s Service) StreamQuery(ctx context.Context, cfg Config, sql string, limits QueryLimits, emit func(StreamItem) error) (QueryStats, error) {
	started := time.Now()
	analysis, err := AnalyzeStatement(sql)
	if err != nil {
		return QueryStats{}, err
	}
	if analysis.Class != StatementPushQuery {
		return QueryStats{}, fmt.Errorf("push query endpoint requires SELECT with EMIT CHANGES")
	}
	limits, err = normalizeQueryLimits(limits)
	if err != nil {
		return QueryStats{}, err
	}
	response, cancel, err := s.openQueryStream(ctx, cfg, sql)
	if err != nil {
		return QueryStats{}, err
	}
	defer cancel()
	defer response.Body.Close()
	reader := &io.LimitedReader{R: response.Body, N: limits.Bytes + 1}
	decoder := json.NewDecoder(reader)
	stats := QueryStats{}
	for sequence := 0; ; sequence++ {
		var payload json.RawMessage
		if err := decoder.Decode(&payload); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return stats, fmt.Errorf("decode ksqlDB query stream: %w", err)
		}
		row := streamPayloadIsRow(payload)
		if row && stats.Rows >= limits.Rows {
			stats.Truncated = true
			break
		}
		if row {
			stats.Rows++
		}
		if err := emit(StreamItem{Sequence: sequence, Row: row, Payload: payload}); err != nil {
			return stats, err
		}
	}
	stats.Bytes = limits.Bytes + 1 - reader.N
	stats.Elapsed = time.Since(started)
	if reader.N <= 0 {
		stats.Truncated = true
	}
	return stats, nil
}

func (s Service) openQueryStream(ctx context.Context, cfg Config, sql string) (*http.Response, context.CancelFunc, error) {
	baseURL, err := normalizeBaseURL(cfg.URL)
	if err != nil {
		return nil, func() {}, err
	}
	timeout := cfg.Timeout
	if timeout <= 0 || timeout > defaultPushTimeout {
		timeout = defaultPushTimeout
	}
	streamContext, cancel := context.WithTimeout(ctx, timeout)
	body, err := json.Marshal(map[string]any{"sql": sql, "properties": map[string]string{}})
	if err != nil {
		cancel()
		return nil, func() {}, fmt.Errorf("encode ksqlDB query stream request: %w", err)
	}
	request, err := http.NewRequestWithContext(streamContext, http.MethodPost, baseURL+"/query-stream", bytes.NewReader(body))
	if err != nil {
		cancel()
		return nil, func() {}, fmt.Errorf("create ksqlDB query stream request: %w", err)
	}
	request.Header.Set("Accept", "application/vnd.ksqlapi.delimited.v1")
	request.Header.Set("Content-Type", "application/vnd.ksqlapi.delimited.v1")
	if err := applyAuthentication(request, cfg); err != nil {
		cancel()
		return nil, func() {}, err
	}
	client := s.client
	if client == nil {
		client = http.DefaultClient
	}
	response, err := client.Do(request)
	if err != nil {
		cancel()
		return nil, func() {}, fmt.Errorf("call ksqlDB query stream: %w", err)
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		response.Body.Close()
		cancel()
		return nil, func() {}, fmt.Errorf("ksqlDB returned HTTP %d", response.StatusCode)
	}
	return response, cancel, nil
}

func normalizeQueryLimits(limits QueryLimits) (QueryLimits, error) {
	if limits.Rows == 0 {
		limits.Rows = defaultQueryRows
	}
	if limits.Bytes == 0 {
		limits.Bytes = defaultQueryBytes
	}
	if limits.Rows < 1 || limits.Rows > maxQueryRows {
		return QueryLimits{}, fmt.Errorf("query row limit must be between 1 and %d", maxQueryRows)
	}
	if limits.Bytes < 1024 || limits.Bytes > maxQueryBytes {
		return QueryLimits{}, fmt.Errorf("query byte limit must be between 1024 and %d", maxQueryBytes)
	}
	return limits, nil
}

func boundPullStatement(sql string, rowLimit int) string {
	statement := strings.TrimSpace(sql)
	if match := trailingLimitPattern.FindStringSubmatch(statement); len(match) == 2 {
		current, _ := strconv.Atoi(match[1])
		if current <= rowLimit {
			return statement
		}
		return trailingLimitPattern.ReplaceAllString(statement, fmt.Sprintf("LIMIT %d;", rowLimit))
	}
	statement = strings.TrimSuffix(statement, ";")
	return fmt.Sprintf("%s LIMIT %d;", statement, rowLimit)
}

func normalizeSingleStatement(sql string) (string, error) {
	statement := strings.TrimSpace(sql)
	if statement == "" {
		return "", fmt.Errorf("ksqlDB statement is required")
	}
	withoutTrailing := strings.TrimSuffix(statement, ";")
	if strings.Contains(withoutTrailing, ";") {
		return "", fmt.Errorf("exactly one ksqlDB statement is required")
	}
	return withoutTrailing, nil
}

func statementObjects(statement string) []string {
	matches := objectPattern.FindAllStringSubmatch(statement, -1)
	seen := make(map[string]struct{}, len(matches))
	objects := make([]string, 0, len(matches))
	for _, match := range matches {
		name := strings.ToUpper(match[1])
		if _, exists := seen[name]; exists {
			continue
		}
		seen[name] = struct{}{}
		objects = append(objects, name)
	}
	return objects
}

func statementResponseMessage(response []map[string]any) string {
	for _, block := range response {
		if message := firstString(block, "message", "commandStatus", "warning"); message != "-" {
			return message
		}
	}
	return "Statement accepted"
}

func streamPayloadIsRow(payload json.RawMessage) bool {
	var value map[string]json.RawMessage
	if json.Unmarshal(payload, &value) != nil {
		return false
	}
	_, row := value["row"]
	if row {
		return true
	}
	_, columns := value["columns"]
	return columns
}
