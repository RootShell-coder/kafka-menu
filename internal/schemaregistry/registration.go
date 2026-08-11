package schemaregistry

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

type RegisterSchemaRequest struct {
	Subject    string
	SchemaType string
	Schema     string
	References []SchemaReference
	Metadata   *SchemaMetadata
	RuleSet    *SchemaRuleSet
	Normalize  bool
}

type RegisterSchemaResult struct {
	ID int `json:"id"`
}

func (s Service) RegisterSchema(ctx context.Context, cfg Config, request RegisterSchemaRequest) (RegisterSchemaResult, error) {
	if err := normalizeRegistrationRequest(&request); err != nil {
		return RegisterSchemaResult{}, err
	}
	var result RegisterSchemaResult
	path := fmt.Sprintf("/subjects/%s/versions", url.PathEscape(request.Subject))
	if request.Normalize {
		path += "?normalize=true"
	}
	if err := s.doJSON(ctx, cfg, http.MethodPost, path, registrationRequestBody(request), &result); err != nil {
		return RegisterSchemaResult{}, err
	}
	return result, nil
}

func normalizeRegistrationRequest(request *RegisterSchemaRequest) error {
	request.Subject = strings.TrimSpace(request.Subject)
	request.SchemaType = strings.ToUpper(strings.TrimSpace(request.SchemaType))
	request.Schema = strings.TrimSpace(request.Schema)
	if request.Subject == "" {
		return fmt.Errorf("schema registry subject is required")
	}
	if request.Schema == "" {
		return fmt.Errorf("schema body is required")
	}
	if request.SchemaType == "" {
		request.SchemaType = "AVRO"
	}
	return ValidateSchemaOptions(request.Metadata, request.RuleSet)
}

func registrationRequestBody(request RegisterSchemaRequest) map[string]any {
	body := map[string]any{"schema": request.Schema, "schemaType": request.SchemaType}
	if len(request.References) > 0 {
		body["references"] = request.References
	}
	if request.Metadata != nil {
		body["metadata"] = request.Metadata
	}
	if request.RuleSet != nil {
		body["ruleSet"] = request.RuleSet
	}
	return body
}
