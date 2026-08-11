package connectinstaller

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const maxResponseBytes int64 = 64 << 10

type Result struct {
	Status          string `json:"status"`
	RestartRequired bool   `json:"restart_required"`
}

type StagedArchive struct {
	StageID   string `json:"stage_id"`
	SHA256    string `json:"sha256"`
	SizeBytes int64  `json:"size_bytes"`
	Owner     string `json:"owner"`
	Name      string `json:"name"`
	Version   string `json:"version"`
}

type Component struct {
	Owner   string `json:"owner"`
	Name    string `json:"name"`
	Version string `json:"version"`
}

func (c *Client) List(ctx context.Context, connectURL string) ([]Component, error) {
	request, err := c.request(ctx, connectURL, http.MethodGet, "/v1/plugins", nil)
	if err != nil {
		return nil, err
	}
	response, err := c.httpClient.Do(request)
	if err != nil {
		return nil, fmt.Errorf("call Kafka Connect plugin installer: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, maxResponseBytes))
		return nil, fmt.Errorf("Kafka Connect plugin installer returned HTTP %d", response.StatusCode)
	}
	var payload struct {
		Components []Component `json:"components"`
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, maxResponseBytes)).Decode(&payload); err != nil {
		return nil, fmt.Errorf("decode Kafka Connect plugin installer response: %w", err)
	}
	return payload.Components, nil
}

type Client struct {
	httpClient *http.Client
	token      string
}

func NewClient(token string) *Client {
	return &Client{httpClient: &http.Client{Timeout: 10 * time.Minute}, token: strings.TrimSpace(token)}
}

func (c *Client) Available(ctx context.Context, connectURL string) error {
	request, err := c.request(ctx, connectURL, http.MethodGet, "/healthz", nil)
	if err != nil {
		return err
	}
	response, err := c.httpClient.Do(request)
	if err != nil {
		return fmt.Errorf("call Kafka Connect plugin installer: %w", err)
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, maxResponseBytes))
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("Kafka Connect plugin installer returned HTTP %d", response.StatusCode)
	}
	return nil
}

func (c *Client) Stage(ctx context.Context, connectURL string, component Component, archive io.Reader) (StagedArchive, error) {
	request, err := c.request(ctx, connectURL, http.MethodPost, "/v1/plugins/stage", archive)
	if err != nil {
		return StagedArchive{}, err
	}
	request.Header.Set("Content-Type", "application/zip")
	request.Header.Set("X-Kafkamenu-Plugin-Owner", component.Owner)
	request.Header.Set("X-Kafkamenu-Plugin-Name", component.Name)
	request.Header.Set("X-Kafkamenu-Plugin-Version", component.Version)
	response, err := c.httpClient.Do(request)
	if err != nil {
		return StagedArchive{}, fmt.Errorf("stage Kafka Connect plugin archive: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, maxResponseBytes))
		return StagedArchive{}, fmt.Errorf("Kafka Connect plugin installer returned HTTP %d", response.StatusCode)
	}
	var staged StagedArchive
	if err := json.NewDecoder(io.LimitReader(response.Body, maxResponseBytes)).Decode(&staged); err != nil {
		return StagedArchive{}, fmt.Errorf("decode staged plugin response: %w", err)
	}
	return staged, nil
}

func (c *Client) Install(ctx context.Context, connectURL string, staged StagedArchive) (Result, error) {
	payload, err := json.Marshal(map[string]string{"stage_id": staged.StageID, "sha256": staged.SHA256, "coordinate": staged.Owner + "/" + staged.Name + ":" + staged.Version})
	if err != nil {
		return Result{}, err
	}
	return c.mutatePayload(ctx, connectURL, "/v1/plugins/install", payload)
}

func (c *Client) Remove(ctx context.Context, connectURL, coordinate string) (Result, error) {
	return c.mutate(ctx, connectURL, "/v1/plugins/remove", coordinate)
}

func (c *Client) mutate(ctx context.Context, connectURL, path, coordinate string) (Result, error) {
	payload, err := json.Marshal(map[string]string{"coordinate": coordinate})
	if err != nil {
		return Result{}, err
	}
	return c.mutatePayload(ctx, connectURL, path, payload)
}

func (c *Client) mutatePayload(ctx context.Context, connectURL, path string, payload []byte) (Result, error) {
	request, err := c.request(ctx, connectURL, http.MethodPost, path, bytes.NewReader(payload))
	if err != nil {
		return Result{}, err
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := c.httpClient.Do(request)
	if err != nil {
		return Result{}, fmt.Errorf("call Kafka Connect plugin installer: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, maxResponseBytes))
		return Result{}, fmt.Errorf("Kafka Connect plugin installer returned HTTP %d", response.StatusCode)
	}
	var result Result
	if err := json.NewDecoder(io.LimitReader(response.Body, maxResponseBytes)).Decode(&result); err != nil {
		return Result{}, fmt.Errorf("decode Kafka Connect plugin installer response: %w", err)
	}
	return result, nil
}

func (c *Client) request(ctx context.Context, connectURL, method, path string, body io.Reader) (*http.Request, error) {
	if c == nil || len(c.token) < 32 {
		return nil, fmt.Errorf("Kafka Connect plugin installer is not configured")
	}
	endpoint, err := installerURL(connectURL)
	if err != nil {
		return nil, err
	}
	request, err := http.NewRequestWithContext(ctx, method, endpoint+path, body)
	if err != nil {
		return nil, fmt.Errorf("create Kafka Connect plugin installer request: %w", err)
	}
	request.Header.Set("Authorization", "Bearer "+c.token)
	return request, nil
}

func installerURL(connectURL string) (string, error) {
	parsed, err := url.Parse(strings.TrimSpace(connectURL))
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Hostname() == "" || parsed.User != nil {
		return "", fmt.Errorf("Kafka Connect URL cannot identify its plugin installer")
	}
	host := net.JoinHostPort(parsed.Hostname(), "8090")
	return (&url.URL{Scheme: parsed.Scheme, Host: host}).String(), nil
}
