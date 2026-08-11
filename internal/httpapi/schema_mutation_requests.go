package httpapi

import "github.com/RootShell-coder/kafka-menu/internal/schemaregistry"

type schemaReferenceRequest struct {
	Name    string `json:"name"`
	Subject string `json:"subject"`
	Version int    `json:"version"`
}

type schemaVersionMutationRequest struct {
	SchemaType   string                         `json:"schema_type"`
	Schema       string                         `json:"schema"`
	References   []schemaReferenceRequest       `json:"references"`
	Metadata     *schemaregistry.SchemaMetadata `json:"metadata,omitempty"`
	RuleSet      *schemaregistry.SchemaRuleSet  `json:"rule_set,omitempty"`
	Normalize    bool                           `json:"normalize,omitempty"`
	PreviewToken string                         `json:"preview_token"`
	Confirmation string                         `json:"confirmation"`
}

type schemaDeleteRequest struct {
	Permanent    bool   `json:"permanent"`
	Confirmation string `json:"confirmation"`
}

type schemaCompatibilityRequest struct {
	Level        string `json:"level"`
	Confirmation string `json:"confirmation"`
}
