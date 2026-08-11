package ksqldb

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

func (s Service) getJSON(ctx context.Context, cfg Config, path string, target any) error {
	return s.doJSON(ctx, cfg, http.MethodGet, path, nil, target)
}

func (s Service) doJSON(ctx context.Context, cfg Config, method, path string, body io.Reader, target any) error {
	responseLimit := maxKSQLMetadataResponseBytes
	if path == "/query" {
		responseLimit = maxKSQLQueryResponseBytes
	}
	return s.doJSONLimited(ctx, cfg, method, path, body, target, responseLimit)
}

func (s Service) doJSONLimited(ctx context.Context, cfg Config, method, path string, body io.Reader, target any, responseLimit int64) error {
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
	request, err := http.NewRequestWithContext(ctx, method, baseURL+path, body)
	if err != nil {
		return fmt.Errorf("create ksqlDB request: %w", err)
	}
	request.Header.Set("Accept", "application/json")
	if body != nil {
		request.Header.Set("Content-Type", "application/vnd.ksql.v1+json; charset=utf-8")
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
		return fmt.Errorf("call ksqlDB: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return fmt.Errorf("ksqlDB returned HTTP %d", response.StatusCode)
	}
	if err := decodeLimitedJSON(response.Body, target, responseLimit); err != nil {
		return fmt.Errorf("decode ksqlDB response: %w", err)
	}
	return nil
}

func applyAuthentication(request *http.Request, cfg Config) error {
	switch strings.TrimSpace(cfg.AuthType) {
	case "":
		if cfg.Username != "" || cfg.Password != "" || cfg.BearerToken != "" {
			return fmt.Errorf("ksqlDB credentials require an auth type")
		}
	case "basic":
		if strings.TrimSpace(cfg.Username) == "" || cfg.Password == "" || cfg.BearerToken != "" {
			return fmt.Errorf("ksqlDB basic authentication requires username and password only")
		}
		request.SetBasicAuth(cfg.Username, cfg.Password)
	case "bearer":
		if cfg.Username != "" || cfg.Password != "" || cfg.BearerToken == "" {
			return fmt.Errorf("ksqlDB bearer authentication requires token only")
		}
		request.Header.Set("Authorization", "Bearer "+cfg.BearerToken)
	default:
		return fmt.Errorf("unsupported ksqlDB authentication type")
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

func normalizeBaseURL(value string) (string, error) {
	value = strings.TrimRight(strings.TrimSpace(value), "/")
	if value == "" {
		return "", fmt.Errorf("ksqlDB URL is not configured")
	}
	parsed, err := url.Parse(value)
	if err != nil {
		return "", fmt.Errorf("parse ksqlDB URL: %w", err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return "", fmt.Errorf("ksqlDB URL must use http or https")
	}
	if parsed.Host == "" {
		return "", fmt.Errorf("ksqlDB URL host is required")
	}
	if parsed.User != nil {
		return "", fmt.Errorf("ksqlDB URL must not contain credentials")
	}
	return parsed.String(), nil
}
