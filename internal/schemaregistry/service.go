package schemaregistry

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"
)

const maxSchemaRegistryResponseBytes int64 = 16 << 20

type Config struct {
	URL         string
	Timeout     time.Duration
	AuthType    string
	Username    string
	Password    string
	BearerToken string
}

type Subject struct {
	Name string
}

type Schema struct {
	Subject    string            `json:"subject"`
	Version    int               `json:"version"`
	ID         int               `json:"id"`
	SchemaType string            `json:"schemaType"`
	Schema     string            `json:"schema"`
	References []SchemaReference `json:"references,omitempty"`
	Metadata   *SchemaMetadata   `json:"metadata,omitempty"`
	RuleSet    *SchemaRuleSet    `json:"ruleSet,omitempty"`
}

type SchemaReference struct {
	Name    string `json:"name"`
	Subject string `json:"subject"`
	Version int    `json:"version"`
}

type Compatibility struct {
	Level               string `json:"compatibilityLevel"`
	Inherited           bool   `json:"-"`
	MetadataAdvertised  bool   `json:"-"`
	RuleSetAdvertised   bool   `json:"-"`
	NormalizeAdvertised bool   `json:"-"`
}

type ResponseError struct {
	StatusCode int
}

func (e ResponseError) Error() string {
	return fmt.Sprintf("schema registry returned HTTP %d", e.StatusCode)
}

func (c *Compatibility) UnmarshalJSON(data []byte) error {
	var payload struct {
		CompatibilityLevel string `json:"compatibilityLevel"`
		Compatibility      string `json:"compatibility"`
	}
	if err := json.Unmarshal(data, &payload); err != nil {
		return err
	}
	c.Level = payload.CompatibilityLevel
	if c.Level == "" {
		c.Level = payload.Compatibility
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	_, c.MetadataAdvertised = fields["defaultMetadata"]
	if !c.MetadataAdvertised {
		_, c.MetadataAdvertised = fields["overrideMetadata"]
	}
	_, c.RuleSetAdvertised = fields["defaultRuleSet"]
	if !c.RuleSetAdvertised {
		_, c.RuleSetAdvertised = fields["overrideRuleSet"]
	}
	_, c.NormalizeAdvertised = fields["normalize"]
	return nil
}

type UpdateCompatibilityRequest struct {
	Subject string
	Level   string
}

type DeleteSubjectRequest struct {
	Subject   string
	Permanent bool
}

type DeleteSubjectVersionRequest struct {
	Subject   string
	Version   int
	Permanent bool
}

type Service struct {
	client *http.Client
}

func NewService() Service {
	return Service{client: &http.Client{}}
}

func (s Service) ListSubjects(ctx context.Context, cfg Config) ([]Subject, error) {
	baseURL, err := normalizeBaseURL(cfg.URL)
	if err != nil {
		return nil, err
	}

	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 8 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	request, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/subjects", nil)
	if err != nil {
		return nil, fmt.Errorf("create schema registry subjects request: %w", err)
	}
	request.Header.Set("Accept", "application/vnd.schemaregistry.v1+json, application/json")
	if err := applyAuthentication(request, cfg); err != nil {
		return nil, err
	}

	client := s.client
	if client == nil {
		client = http.DefaultClient
	}
	response, err := client.Do(request)
	if err != nil {
		return nil, fmt.Errorf("list schema registry subjects: %w", err)
	}
	defer response.Body.Close()

	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return nil, fmt.Errorf("list schema registry subjects: HTTP %d", response.StatusCode)
	}

	var names []string
	if err := decodeLimitedJSON(response.Body, &names, maxSchemaRegistryResponseBytes); err != nil {
		return nil, fmt.Errorf("decode schema registry subjects: %w", err)
	}

	subjects := make([]Subject, 0, len(names))
	for _, name := range names {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		subjects = append(subjects, Subject{Name: name})
	}
	return subjects, nil
}

func (s Service) ListSubjectVersions(ctx context.Context, cfg Config, subject string) ([]int, error) {
	subject = strings.TrimSpace(subject)
	if subject == "" {
		return nil, fmt.Errorf("schema registry subject is required")
	}

	var versions []int
	if err := s.getJSON(ctx, cfg, fmt.Sprintf("/subjects/%s/versions", url.PathEscape(subject)), &versions); err != nil {
		return nil, err
	}
	sort.Ints(versions)
	return versions, nil
}

func (s Service) GetSchema(ctx context.Context, cfg Config, subject string, version int) (Schema, error) {
	subject = strings.TrimSpace(subject)
	if subject == "" {
		return Schema{}, fmt.Errorf("schema registry subject is required")
	}
	if version <= 0 {
		return Schema{}, fmt.Errorf("schema registry version must be positive")
	}

	var schema Schema
	if err := s.getJSON(ctx, cfg, fmt.Sprintf("/subjects/%s/versions/%d", url.PathEscape(subject), version), &schema); err != nil {
		return Schema{}, err
	}
	if schema.SchemaType == "" {
		schema.SchemaType = "AVRO"
	}
	return schema, nil
}

func (s Service) GetGlobalCompatibility(ctx context.Context, cfg Config) (Compatibility, error) {
	var compatibility Compatibility
	if err := s.getJSON(ctx, cfg, "/config", &compatibility); err != nil {
		return Compatibility{}, err
	}
	return compatibility, nil
}

func (s Service) GetSubjectCompatibility(ctx context.Context, cfg Config, subject string) (Compatibility, error) {
	subject = strings.TrimSpace(subject)
	if subject == "" {
		return Compatibility{}, fmt.Errorf("schema registry subject is required")
	}

	var compatibility Compatibility
	path := fmt.Sprintf("/config/%s", url.PathEscape(subject))
	if err := s.getJSON(ctx, cfg, path, &compatibility); err != nil {
		var responseErr ResponseError
		if !errors.As(err, &responseErr) || responseErr.StatusCode != http.StatusNotFound {
			return Compatibility{}, err
		}
		compatibility, err = s.GetGlobalCompatibility(ctx, cfg)
		if err != nil {
			return Compatibility{}, err
		}
		compatibility.Inherited = true
	}
	return compatibility, nil
}

func (s Service) UpdateCompatibility(ctx context.Context, cfg Config, request UpdateCompatibilityRequest) (Compatibility, error) {
	request.Subject = strings.TrimSpace(request.Subject)
	request.Level = strings.ToUpper(strings.TrimSpace(request.Level))
	if err := validateCompatibilityLevel(request.Level); err != nil {
		return Compatibility{}, err
	}
	path := "/config"
	if request.Subject != "" {
		path = fmt.Sprintf("/config/%s", url.PathEscape(request.Subject))
	}
	var compatibility Compatibility
	if err := s.doJSON(ctx, cfg, http.MethodPut, path, map[string]string{"compatibility": request.Level}, &compatibility); err != nil {
		return Compatibility{}, err
	}
	if compatibility.Level == "" {
		compatibility.Level = request.Level
	}
	return compatibility, nil
}

func (s Service) DeleteSubjectCompatibility(ctx context.Context, cfg Config, subject string) (Compatibility, error) {
	subject = strings.TrimSpace(subject)
	if subject == "" {
		return Compatibility{}, fmt.Errorf("schema registry subject is required")
	}
	var compatibility Compatibility
	path := fmt.Sprintf("/config/%s", url.PathEscape(subject))
	if err := s.doJSON(ctx, cfg, http.MethodDelete, path, nil, &compatibility); err != nil {
		return Compatibility{}, err
	}
	compatibility.Inherited = true
	return compatibility, nil
}

func (s Service) DeleteSubject(ctx context.Context, cfg Config, request DeleteSubjectRequest) ([]int, error) {
	request.Subject = strings.TrimSpace(request.Subject)
	if request.Subject == "" {
		return nil, fmt.Errorf("schema registry subject is required")
	}
	path := fmt.Sprintf("/subjects/%s?permanent=%s", url.PathEscape(request.Subject), formatBoolQuery(request.Permanent))
	var versions []int
	if err := s.doJSON(ctx, cfg, http.MethodDelete, path, nil, &versions); err != nil {
		return nil, err
	}
	sort.Ints(versions)
	return versions, nil
}

func (s Service) DeleteSubjectVersion(ctx context.Context, cfg Config, request DeleteSubjectVersionRequest) (int, error) {
	request.Subject = strings.TrimSpace(request.Subject)
	if request.Subject == "" {
		return 0, fmt.Errorf("schema registry subject is required")
	}
	if request.Version <= 0 {
		return 0, fmt.Errorf("schema registry version must be positive")
	}
	path := fmt.Sprintf("/subjects/%s/versions/%d?permanent=%s", url.PathEscape(request.Subject), request.Version, formatBoolQuery(request.Permanent))
	var version int
	if err := s.doJSON(ctx, cfg, http.MethodDelete, path, nil, &version); err != nil {
		return 0, err
	}
	return version, nil
}

func (s Service) getJSON(ctx context.Context, cfg Config, path string, target any) error {
	return s.doJSON(ctx, cfg, http.MethodGet, path, nil, target)
}

func (s Service) doJSON(ctx context.Context, cfg Config, method, path string, body any, target any) error {
	baseURL, err := normalizeBaseURL(cfg.URL)
	if err != nil {
		return err
	}

	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 8 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var requestBody *bytes.Reader
	if body == nil {
		requestBody = bytes.NewReader(nil)
	} else {
		payload, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("encode schema registry request: %w", err)
		}
		requestBody = bytes.NewReader(payload)
	}

	request, err := http.NewRequestWithContext(ctx, method, baseURL+path, requestBody)
	if err != nil {
		return fmt.Errorf("create schema registry request: %w", err)
	}
	request.Header.Set("Accept", "application/vnd.schemaregistry.v1+json, application/json")
	if body != nil {
		request.Header.Set("Content-Type", "application/vnd.schemaregistry.v1+json")
	}
	if err := applyAuthentication(request, cfg); err != nil {
		return err
	}

	client := s.client
	if client == nil {
		client = http.DefaultClient
	}
	response, err := client.Do(request)
	if err != nil {
		return fmt.Errorf("call schema registry: %w", err)
	}
	defer response.Body.Close()

	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return ResponseError{StatusCode: response.StatusCode}
	}
	if target == nil {
		return nil
	}
	if err := decodeLimitedJSON(response.Body, target, maxSchemaRegistryResponseBytes); err != nil {
		return fmt.Errorf("decode schema registry response: %w", err)
	}
	return nil
}

func decodeLimitedJSON(body io.Reader, target any, limit int64) error {
	if limit <= 0 {
		return fmt.Errorf("response size limit must be positive")
	}
	payload, err := io.ReadAll(io.LimitReader(body, limit+1))
	if err != nil {
		return err
	}
	if int64(len(payload)) > limit {
		return fmt.Errorf("response exceeds %d byte limit", limit)
	}
	return json.Unmarshal(payload, target)
}

func validateCompatibilityLevel(level string) error {
	switch strings.ToUpper(strings.TrimSpace(level)) {
	case "NONE", "BACKWARD", "BACKWARD_TRANSITIVE", "FORWARD", "FORWARD_TRANSITIVE", "FULL", "FULL_TRANSITIVE":
		return nil
	case "":
		return fmt.Errorf("compatibility level is required")
	default:
		return fmt.Errorf("unsupported compatibility level %q", level)
	}
}

func formatBoolQuery(value bool) string {
	if value {
		return "true"
	}
	return "false"
}

func normalizeBaseURL(value string) (string, error) {
	value = strings.TrimRight(strings.TrimSpace(value), "/")
	if value == "" {
		return "", fmt.Errorf("schema registry URL is not configured")
	}

	parsed, err := url.Parse(value)
	if err != nil {
		return "", fmt.Errorf("parse schema registry URL: %w", err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return "", fmt.Errorf("schema registry URL must use http or https")
	}
	if parsed.Host == "" {
		return "", fmt.Errorf("schema registry URL host is required")
	}
	if parsed.User != nil {
		return "", fmt.Errorf("schema registry URL must not contain credentials")
	}
	return parsed.String(), nil
}
