package ksqldb

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"time"
)

var ksqlIdentifierPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

const (
	maxKSQLMetadataResponseBytes int64 = 8 << 20
	maxKSQLQueryResponseBytes    int64 = 32 << 20
)

type Config struct {
	URL         string
	Timeout     time.Duration
	AuthType    string
	Username    string
	Password    string
	BearerToken string
}

type ServerInfo struct {
	Version        string `json:"version"`
	KafkaClusterID string `json:"kafkaClusterId"`
	ServiceID      string `json:"ksqlServiceId"`
	ServerStatus   string `json:"serverStatus"`
}

type Object struct {
	Kind        string
	Name        string
	Topic       string
	KeyFormat   string
	ValueFormat string
	Status      string
	Partitions  string
	Replicas    string
}

type Property struct {
	Name  string
	Value string
}

type Detail struct {
	Title string
	Rows  []Property
	Text  string
}

type QueryResult struct {
	Columns []string
	Rows    [][]any
	Raw     json.RawMessage
}

type Service struct {
	client *http.Client
}

func NewService() Service {
	return Service{client: &http.Client{}}
}

func (s Service) ServerInfo(ctx context.Context, cfg Config) (ServerInfo, error) {
	var response struct {
		KSQLServerInfo ServerInfo `json:"KsqlServerInfo"`
		KsqlServerInfo ServerInfo `json:"ksqlServerInfo"`
	}
	if err := s.getJSON(ctx, cfg, "/info", &response); err != nil {
		return ServerInfo{}, err
	}
	if response.KSQLServerInfo != (ServerInfo{}) {
		return response.KSQLServerInfo, nil
	}
	return response.KsqlServerInfo, nil
}

func (s Service) ListMetadata(ctx context.Context, cfg Config) ([]Object, error) {
	statements := []string{"SHOW STREAMS;", "SHOW TABLES;", "SHOW TOPICS;", "SHOW QUERIES;"}
	objects := make([]Object, 0)
	for _, statement := range statements {
		response, err := s.executeKSQL(ctx, cfg, statement)
		if err != nil {
			return nil, err
		}
		objects = append(objects, parseKSQLMetadataResponse(statement, response)...)
	}
	sort.Slice(objects, func(i, j int) bool {
		if objects[i].Kind != objects[j].Kind {
			return objects[i].Kind < objects[j].Kind
		}
		return objects[i].Name < objects[j].Name
	})
	return objects, nil
}

func (s Service) DescribeSource(ctx context.Context, cfg Config, name string) (Detail, error) {
	identifier, err := validateKSQLIdentifier(name)
	if err != nil {
		return Detail{}, err
	}
	response, err := s.executeKSQL(ctx, cfg, fmt.Sprintf("DESCRIBE EXTENDED %s;", identifier))
	if err != nil {
		return Detail{}, err
	}
	return parseKSQLSourceDescription(identifier, response), nil
}

func (s Service) ExplainQuery(ctx context.Context, cfg Config, id string) (Detail, error) {
	identifier, err := validateKSQLIdentifier(id)
	if err != nil {
		return Detail{}, err
	}
	response, err := s.executeKSQL(ctx, cfg, fmt.Sprintf("EXPLAIN %s;", identifier))
	if err != nil {
		return Detail{}, err
	}
	return parseKSQLQueryDescription(identifier, response), nil
}

func (s Service) PullQuery(ctx context.Context, cfg Config, source string, limit int) (QueryResult, error) {
	identifier, err := validateKSQLIdentifier(source)
	if err != nil {
		return QueryResult{}, err
	}
	if limit <= 0 || limit > 500 {
		return QueryResult{}, fmt.Errorf("query limit must be between 1 and 500")
	}
	response, err := s.executeKSQLQuery(ctx, cfg, fmt.Sprintf("SELECT * FROM %s LIMIT %d;", identifier, limit))
	if err != nil {
		return QueryResult{}, err
	}
	return parseKSQLQueryResult(response)
}

func (s Service) TerminateQuery(ctx context.Context, cfg Config, id string) error {
	identifier, err := validateKSQLIdentifier(id)
	if err != nil {
		return err
	}
	_, err = s.executeKSQL(ctx, cfg, fmt.Sprintf("TERMINATE %s;", identifier))
	return err
}

func (s Service) executeKSQL(ctx context.Context, cfg Config, statement string) ([]map[string]any, error) {
	return s.executeJSON(ctx, cfg, "/ksql", statement)
}

func (s Service) executeKSQLQuery(ctx context.Context, cfg Config, statement string) ([]map[string]any, error) {
	return s.executeJSON(ctx, cfg, "/query", statement)
}

func (s Service) executeKSQLQueryLimited(ctx context.Context, cfg Config, statement string, responseLimit int64) ([]map[string]any, error) {
	body, err := json.Marshal(map[string]any{"ksql": statement, "streamsProperties": map[string]string{}})
	if err != nil {
		return nil, fmt.Errorf("encode ksqlDB request: %w", err)
	}
	var response []map[string]any
	if err := s.doJSONLimited(ctx, cfg, http.MethodPost, "/query", bytes.NewReader(body), &response, responseLimit); err != nil {
		return nil, err
	}
	return response, nil
}

func (s Service) executeJSON(ctx context.Context, cfg Config, path, statement string) ([]map[string]any, error) {
	body, err := json.Marshal(map[string]any{"ksql": statement, "streamsProperties": map[string]string{}})
	if err != nil {
		return nil, fmt.Errorf("encode ksqlDB request: %w", err)
	}
	var response []map[string]any
	if err := s.doJSON(ctx, cfg, http.MethodPost, path, bytes.NewReader(body), &response); err != nil {
		return nil, err
	}
	return response, nil
}

func validateKSQLIdentifier(value string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", fmt.Errorf("ksqlDB identifier is required")
	}
	if !ksqlIdentifierPattern.MatchString(value) {
		return "", fmt.Errorf("ksqlDB identifier %q contains unsupported characters", value)
	}
	return value, nil
}
