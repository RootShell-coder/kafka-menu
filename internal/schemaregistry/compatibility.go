package schemaregistry

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

type CompatibilityCheck struct {
	Compatible bool     `json:"is_compatible"`
	Messages   []string `json:"messages,omitempty"`
}

func (s Service) CheckCompatibility(ctx context.Context, cfg Config, request RegisterSchemaRequest) (CompatibilityCheck, error) {
	request.Subject = strings.TrimSpace(request.Subject)
	if request.Subject == "" {
		return CompatibilityCheck{}, fmt.Errorf("schema registry subject is required")
	}
	request.SchemaType = strings.ToUpper(strings.TrimSpace(request.SchemaType))
	if request.SchemaType == "" {
		request.SchemaType = "AVRO"
	}
	if err := normalizeRegistrationRequest(&request); err != nil {
		return CompatibilityCheck{}, err
	}
	body := registrationRequestBody(request)
	var result CompatibilityCheck
	path := fmt.Sprintf("/compatibility/subjects/%s/versions/latest?verbose=true", url.PathEscape(request.Subject))
	if request.Normalize {
		path += "&normalize=true"
	}
	if err := s.doJSON(ctx, cfg, http.MethodPost, path, body, &result); err != nil {
		return CompatibilityCheck{}, err
	}
	return result, nil
}
