package httpapi

import "github.com/RootShell-coder/kafka-menu/internal/schemaregistry"

type SchemaPreviewResponse struct {
	Valid                 bool                                  `json:"valid"`
	Diagnostics           []schemaregistry.ValidationDiagnostic `json:"diagnostics"`
	CompatibilityChecked  bool                                  `json:"compatibility_checked"`
	Compatible            bool                                  `json:"compatible"`
	CompatibilityMessages []string                              `json:"compatibility_messages"`
	ExistingSubject       bool                                  `json:"existing_subject"`
	BaseVersion           int                                   `json:"base_version"`
	PreviewToken          string                                `json:"preview_token,omitempty"`
	ExpiresAt             string                                `json:"expires_at,omitempty"`
}

type SchemaMutationResponse struct {
	Success  bool   `json:"success"`
	ID       int    `json:"id,omitempty"`
	Version  int    `json:"version,omitempty"`
	Versions []int  `json:"versions,omitempty"`
	Level    string `json:"level,omitempty"`
}
