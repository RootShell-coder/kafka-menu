package schemaregistry

import (
	"context"
	"sort"
	"strings"
)

type Capabilities struct {
	SchemaTypes         []string
	MetadataAdvertised  bool
	RuleSetAdvertised   bool
	NormalizeAdvertised bool
	RestoreSupported    bool
	RestoreExplanation  string
}

func (s Service) DiscoverCapabilities(ctx context.Context, cfg Config) (Capabilities, error) {
	var schemaTypes []string
	if err := s.getJSON(ctx, cfg, "/schemas/types", &schemaTypes); err != nil {
		return Capabilities{}, err
	}
	compatibility, err := s.GetGlobalCompatibility(ctx, cfg)
	if err != nil {
		return Capabilities{}, err
	}
	normalized := make([]string, 0, len(schemaTypes))
	seen := make(map[string]struct{}, len(schemaTypes))
	for _, schemaType := range schemaTypes {
		schemaType = strings.ToUpper(strings.TrimSpace(schemaType))
		if schemaType == "" {
			continue
		}
		if _, exists := seen[schemaType]; exists {
			continue
		}
		seen[schemaType] = struct{}{}
		normalized = append(normalized, schemaType)
	}
	sort.Strings(normalized)
	return Capabilities{
		SchemaTypes:         normalized,
		MetadataAdvertised:  compatibility.MetadataAdvertised,
		RuleSetAdvertised:   compatibility.RuleSetAdvertised,
		NormalizeAdvertised: compatibility.NormalizeAdvertised,
		RestoreSupported:    false,
		RestoreExplanation:  "Confluent-compatible Schema Registry does not advertise an undelete endpoint",
	}, nil
}
