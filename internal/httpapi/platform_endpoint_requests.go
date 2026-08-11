package httpapi

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type platformEndpointRequest struct {
	Kind               storage.PlatformEndpointKind `json:"kind"`
	Name               string                       `json:"name"`
	URL                string                       `json:"url"`
	Enabled            *bool                        `json:"enabled,omitempty"`
	Default            *bool                        `json:"default,omitempty"`
	RequestTimeoutMS   int64                        `json:"request_timeout_ms,omitempty"`
	RowLimit           int                          `json:"row_limit,omitempty"`
	ByteLimit          int64                        `json:"byte_limit,omitempty"`
	TaskLogURLTemplate *string                      `json:"task_log_url_template,omitempty"`
	Credential         *platformCredentialRequest   `json:"credential,omitempty"`
	ClearCredential    bool                         `json:"clear_credential,omitempty"`
}

type platformCredentialRequest struct {
	AuthType    string `json:"auth_type"`
	Username    string `json:"username,omitempty"`
	Password    string `json:"password,omitempty"`
	BearerToken string `json:"bearer_token,omitempty"`
}

func (request platformEndpointRequest) endpoint(id, clusterID string) (storage.PlatformEndpoint, *storage.PlatformCredential, error) {
	if request.Credential != nil && request.ClearCredential {
		return storage.PlatformEndpoint{}, nil, fmt.Errorf("credential replacement and removal are mutually exclusive")
	}
	if _, ok := parsePlatformEndpointKind(string(request.Kind)); !ok {
		return storage.PlatformEndpoint{}, nil, fmt.Errorf("unsupported platform endpoint kind")
	}
	name := strings.TrimSpace(request.Name)
	if name == "" || len(name) > 120 {
		return storage.PlatformEndpoint{}, nil, fmt.Errorf("endpoint name must contain 1 to 120 characters")
	}
	endpointURL, err := validatePlatformEndpointURL(request.URL)
	if err != nil {
		return storage.PlatformEndpoint{}, nil, err
	}
	if id == "" {
		id = newPlatformEndpointID(request.Kind)
	}
	enabled := true
	if request.Enabled != nil {
		enabled = *request.Enabled
	}
	defaultEndpoint := false
	if request.Default != nil {
		defaultEndpoint = *request.Default
	}
	timeout := request.RequestTimeoutMS
	if timeout == 0 {
		timeout = 10000
	}
	rows := request.RowLimit
	if rows == 0 {
		rows = 500
	}
	bytes := request.ByteLimit
	if bytes == 0 {
		bytes = 32 << 20
	}
	endpoint := storage.PlatformEndpoint{
		ID: id, ClusterID: clusterID, Kind: request.Kind, Name: name, URL: endpointURL,
		Enabled: enabled, Default: defaultEndpoint, RequestTimeout: time.Duration(timeout) * time.Millisecond,
		RowLimit: rows, ByteLimit: bytes, HealthStatus: "unknown",
	}
	if request.TaskLogURLTemplate != nil {
		endpoint.TaskLogURLTemplate = strings.TrimSpace(*request.TaskLogURLTemplate)
	}
	if err := storage.ValidateTaskLogURLTemplate(request.Kind, endpoint.TaskLogURLTemplate); err != nil {
		return storage.PlatformEndpoint{}, nil, err
	}
	var credential *storage.PlatformCredential
	if request.Credential != nil {
		credential = &storage.PlatformCredential{
			AuthType: strings.TrimSpace(request.Credential.AuthType), Username: strings.TrimSpace(request.Credential.Username),
			Password: request.Credential.Password, BearerToken: request.Credential.BearerToken,
		}
		if len(credential.Username) > 512 || len(credential.Password) > 16384 || len(credential.BearerToken) > 32768 {
			return storage.PlatformEndpoint{}, nil, fmt.Errorf("platform endpoint credential exceeds its size limit")
		}
	}
	return endpoint, credential, nil
}

func validatePlatformEndpointURL(value string) (string, error) {
	value = strings.TrimRight(strings.TrimSpace(value), "/")
	parsed, err := url.Parse(value)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return "", fmt.Errorf("platform endpoint URL must be an absolute HTTP or HTTPS URL")
	}
	if parsed.User != nil {
		return "", fmt.Errorf("platform endpoint URL must not contain credentials")
	}
	return parsed.String(), nil
}

func newPlatformEndpointID(kind storage.PlatformEndpointKind) string {
	var value [12]byte
	if _, err := rand.Read(value[:]); err != nil {
		return fmt.Sprintf("%s-%d", kind, time.Now().UnixNano())
	}
	return string(kind) + "-" + hex.EncodeToString(value[:])
}
