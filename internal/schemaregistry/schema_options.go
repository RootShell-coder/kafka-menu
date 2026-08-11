package schemaregistry

import (
	"fmt"
	"strings"
)

const (
	MaxMetadataEntries = 128
	MaxSchemaRules     = 64
	maxOptionTextBytes = 4096
)

type SchemaMetadata struct {
	Tags       map[string][]string `json:"tags,omitempty"`
	Properties map[string]string   `json:"properties,omitempty"`
	Sensitive  []string            `json:"sensitive,omitempty"`
}

type SchemaRuleSet struct {
	MigrationRules []SchemaRule `json:"migrationRules,omitempty"`
	DomainRules    []SchemaRule `json:"domainRules,omitempty"`
}

type SchemaRule struct {
	Name      string            `json:"name"`
	Doc       string            `json:"doc,omitempty"`
	Kind      string            `json:"kind"`
	Mode      string            `json:"mode"`
	Type      string            `json:"type"`
	Tags      []string          `json:"tags,omitempty"`
	Params    map[string]string `json:"params,omitempty"`
	Expr      string            `json:"expr,omitempty"`
	OnSuccess string            `json:"onSuccess,omitempty"`
	OnFailure string            `json:"onFailure,omitempty"`
	Disabled  bool              `json:"disabled,omitempty"`
}

func ValidateSchemaOptions(metadata *SchemaMetadata, ruleSet *SchemaRuleSet) error {
	if metadata != nil {
		if len(metadata.Properties) > MaxMetadataEntries || len(metadata.Tags) > MaxMetadataEntries || len(metadata.Sensitive) > MaxMetadataEntries {
			return fmt.Errorf("schema metadata collections are limited to %d entries", MaxMetadataEntries)
		}
		for key, value := range metadata.Properties {
			if err := validateOptionPair("metadata property", key, value); err != nil {
				return err
			}
		}
		for entity, tags := range metadata.Tags {
			if strings.TrimSpace(entity) == "" || len(entity) > maxOptionTextBytes || len(tags) > MaxMetadataEntries {
				return fmt.Errorf("metadata tag entity is required and bounded")
			}
			for _, tag := range tags {
				if err := validateOptionText("metadata tag", tag); err != nil {
					return err
				}
			}
		}
		for _, key := range metadata.Sensitive {
			if err := validateOptionText("sensitive property", key); err != nil {
				return err
			}
		}
	}
	if ruleSet == nil {
		return nil
	}
	rules := append(append([]SchemaRule(nil), ruleSet.MigrationRules...), ruleSet.DomainRules...)
	if len(rules) > MaxSchemaRules {
		return fmt.Errorf("schema rules are limited to %d", MaxSchemaRules)
	}
	seen := make(map[string]struct{}, len(rules))
	for index := range rules {
		rule := &rules[index]
		rule.Name, rule.Kind, rule.Mode, rule.Type = strings.TrimSpace(rule.Name), strings.ToUpper(strings.TrimSpace(rule.Kind)), strings.ToUpper(strings.TrimSpace(rule.Mode)), strings.TrimSpace(rule.Type)
		if rule.Name == "" || rule.Type == "" {
			return fmt.Errorf("each schema rule requires name and type")
		}
		if _, exists := seen[rule.Name]; exists {
			return fmt.Errorf("schema rule name %q is duplicated", rule.Name)
		}
		seen[rule.Name] = struct{}{}
		if rule.Kind != "CONDITION" && rule.Kind != "TRANSFORM" {
			return fmt.Errorf("schema rule %q has unsupported kind", rule.Name)
		}
		if !validRuleMode(rule.Mode) {
			return fmt.Errorf("schema rule %q has unsupported mode", rule.Name)
		}
		for key, value := range rule.Params {
			if err := validateOptionPair("rule parameter", key, value); err != nil {
				return err
			}
		}
		for _, value := range []string{rule.Name, rule.Doc, rule.Type, rule.Expr, rule.OnSuccess, rule.OnFailure} {
			if len(value) > maxOptionTextBytes {
				return fmt.Errorf("schema rule field exceeds %d bytes", maxOptionTextBytes)
			}
		}
	}
	return nil
}

func validRuleMode(mode string) bool {
	switch mode {
	case "UPGRADE", "DOWNGRADE", "UPDOWN", "WRITE", "READ", "WRITEREAD":
		return true
	default:
		return false
	}
}

func validateOptionPair(kind, key, value string) error {
	if strings.TrimSpace(key) == "" || len(key) > maxOptionTextBytes || len(value) > maxOptionTextBytes {
		return fmt.Errorf("%s key/value is required and bounded", kind)
	}
	return nil
}

func validateOptionText(kind, value string) error {
	if strings.TrimSpace(value) == "" || len(value) > maxOptionTextBytes {
		return fmt.Errorf("%s is required and bounded", kind)
	}
	return nil
}
