package httpapi

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"

	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

const (
	messageMaskingModeNone          = "none"
	messageMaskingModeShowByDefault = "json_show_by_default"
	messageMaskingModeMaskByDefault = "json_mask_by_default"
	defaultMaskReplacement          = "xxxx"
	messageMaskingSettingKey        = "message.masking"
	maxMessageMaskingConfigBytes    = 1 << 20
)

type SettingReader interface {
	GetSetting(context.Context, string) (string, error)
}

type SettingMutationStore interface {
	SetSettingWithAudit(context.Context, string, string, storage.AuditEvent) error
}

type MessageMaskingConfig struct {
	Mode        string               `json:"mode"`
	Replacement string               `json:"replacement"`
	Rules       []MessageMaskingRule `json:"rules"`
}

type MessageMaskingRule struct {
	Description  string   `json:"description"`
	TopicPattern string   `json:"topic_pattern"`
	JSONPaths    []string `json:"json_paths"`
}

type compiledMessageMasking struct {
	mode        string
	replacement string
	rules       []compiledMessageMaskingRule
}

type compiledMessageMaskingRule struct {
	topic *regexp.Regexp
	paths *maskPathNode
}

type maskPathNode struct {
	terminal bool
	children map[string]*maskPathNode
}

func (s Server) loadMessageMasking(ctx context.Context) (compiledMessageMasking, error) {
	config, err := s.readMessageMaskingConfig(ctx)
	if err != nil {
		return compiledMessageMasking{}, err
	}
	return compileMessageMasking(config)
}

func (s Server) readMessageMaskingConfig(ctx context.Context) (MessageMaskingConfig, error) {
	if s.settings == nil {
		return normalizeMessageMaskingConfig(MessageMaskingConfig{}), nil
	}
	value, err := s.settings.GetSetting(ctx, messageMaskingSettingKey)
	if errors.Is(err, storage.ErrNotFound) {
		return normalizeMessageMaskingConfig(MessageMaskingConfig{}), nil
	}
	if err != nil {
		return MessageMaskingConfig{}, fmt.Errorf("load message masking policy: %w", err)
	}
	if len(value) > maxMessageMaskingConfigBytes {
		return MessageMaskingConfig{}, fmt.Errorf("message masking policy exceeds %d bytes", maxMessageMaskingConfigBytes)
	}
	decoder := json.NewDecoder(strings.NewReader(value))
	decoder.DisallowUnknownFields()
	var config MessageMaskingConfig
	if err := decoder.Decode(&config); err != nil {
		return MessageMaskingConfig{}, fmt.Errorf("decode message masking policy: %w", err)
	}
	if decoder.Decode(&struct{}{}) != io.EOF {
		return MessageMaskingConfig{}, fmt.Errorf("decode message masking policy: trailing JSON content")
	}
	if _, err := compileMessageMasking(config); err != nil {
		return MessageMaskingConfig{}, err
	}
	return normalizeMessageMaskingConfig(config), nil
}

func normalizeMessageMaskingConfig(config MessageMaskingConfig) MessageMaskingConfig {
	if strings.TrimSpace(config.Mode) == "" {
		config.Mode = messageMaskingModeNone
	}
	if config.Replacement == "" {
		config.Replacement = defaultMaskReplacement
	}
	if config.Rules == nil {
		config.Rules = []MessageMaskingRule{}
	}
	return config
}

func compileMessageMasking(config MessageMaskingConfig) (compiledMessageMasking, error) {
	mode := strings.TrimSpace(config.Mode)
	if mode == "" {
		mode = messageMaskingModeNone
	}
	if mode != messageMaskingModeNone && mode != messageMaskingModeShowByDefault && mode != messageMaskingModeMaskByDefault {
		return compiledMessageMasking{}, fmt.Errorf("unsupported masking mode %q", mode)
	}
	replacement := config.Replacement
	if replacement == "" {
		replacement = defaultMaskReplacement
	}
	if len(replacement) > 256 {
		return compiledMessageMasking{}, fmt.Errorf("mask replacement is limited to 256 bytes")
	}
	if len(config.Rules) > 100 {
		return compiledMessageMasking{}, fmt.Errorf("masking is limited to 100 topic rules")
	}
	compiled := compiledMessageMasking{mode: mode, replacement: replacement, rules: make([]compiledMessageMaskingRule, 0, len(config.Rules))}
	for index, rule := range config.Rules {
		if len(rule.TopicPattern) > 512 || strings.TrimSpace(rule.TopicPattern) == "" {
			return compiledMessageMasking{}, fmt.Errorf("rule %d has an invalid topic pattern", index+1)
		}
		topic, err := regexp.Compile(rule.TopicPattern)
		if err != nil {
			return compiledMessageMasking{}, fmt.Errorf("rule %d topic pattern: %w", index+1, err)
		}
		if len(rule.JSONPaths) > 100 {
			return compiledMessageMasking{}, fmt.Errorf("rule %d exceeds 100 JSON paths", index+1)
		}
		paths := &maskPathNode{children: make(map[string]*maskPathNode)}
		for _, path := range rule.JSONPaths {
			parts, err := maskingPathParts(path)
			if err != nil {
				return compiledMessageMasking{}, fmt.Errorf("rule %d: %w", index+1, err)
			}
			paths.add(parts)
		}
		compiled.rules = append(compiled.rules, compiledMessageMaskingRule{topic: topic, paths: paths})
	}
	return compiled, nil
}

func maskingPathParts(path string) ([]string, error) {
	path = strings.TrimSpace(path)
	path = strings.TrimPrefix(path, "$")
	path = strings.TrimPrefix(path, ".")
	if path == "" {
		return nil, fmt.Errorf("JSON path is required")
	}
	parts := strings.Split(path, ".")
	if len(parts) > 32 {
		return nil, fmt.Errorf("JSON path exceeds 32 segments")
	}
	for _, part := range parts {
		if strings.TrimSpace(part) == "" {
			return nil, fmt.Errorf("JSON path %q contains an empty segment", path)
		}
	}
	return parts, nil
}

func (n *maskPathNode) add(parts []string) {
	for _, part := range parts {
		child := n.children[part]
		if child == nil {
			child = &maskPathNode{children: make(map[string]*maskPathNode)}
			n.children[part] = child
		}
		n = child
	}
	n.terminal = true
}

func (mask compiledMessageMasking) apply(rows []MessageRow) {
	if mask.mode == messageMaskingModeNone {
		return
	}
	for index := range rows {
		paths, matched := mask.pathsForTopic(rows[index].Topic)
		if mask.mode == messageMaskingModeShowByDefault && !matched {
			continue
		}
		mask.applyPayload(&rows[index].KeyBase64, &rows[index].KeyText, &rows[index].KeyDecodeError, &rows[index].KeyEncodingHint, &rows[index].KeyMasked, paths)
		mask.applyPayload(&rows[index].ValueBase64, &rows[index].ValueText, &rows[index].ValueDecodeError, &rows[index].ValueEncodingHint, &rows[index].ValueMasked, paths)
	}
}

func (mask compiledMessageMasking) pathsForTopic(topic string) (*maskPathNode, bool) {
	for _, rule := range mask.rules {
		if rule.topic.MatchString(topic) {
			return rule.paths, true
		}
	}
	return &maskPathNode{}, false
}

func (mask compiledMessageMasking) applyPayload(encoded, text, decodeError, hint *string, masked *bool, paths *maskPathNode) {
	value, ok := messageJSONValue(*encoded, *text)
	if !ok {
		if mask.mode == messageMaskingModeMaskByDefault && (*encoded != "" || *text != "") {
			*encoded, *text, *decodeError, *hint, *masked = "", mask.replacement, "", "masked", true
		}
		return
	}
	transformed, changed := transformMaskedJSON(value, paths, mask.mode == messageMaskingModeMaskByDefault, mask.replacement)
	if !changed {
		return
	}
	serialized, err := json.Marshal(transformed)
	if err != nil {
		return
	}
	*encoded, *text, *decodeError, *hint, *masked = "", string(serialized), "", "masked-json", true
}

func messageJSONValue(encoded, text string) (any, bool) {
	for _, source := range []string{text, decodeBase64Text(encoded)} {
		if source == "" || !json.Valid([]byte(source)) {
			continue
		}
		var value any
		decoder := json.NewDecoder(strings.NewReader(source))
		decoder.UseNumber()
		if decoder.Decode(&value) == nil {
			return value, true
		}
	}
	return nil, false
}

func decodeBase64Text(value string) string {
	decoded, err := base64.StdEncoding.DecodeString(value)
	if err != nil {
		return ""
	}
	return string(decoded)
}

func transformMaskedJSON(value any, paths *maskPathNode, maskByDefault bool, replacement string) (any, bool) {
	if paths != nil && paths.terminal {
		if maskByDefault {
			return value, false
		}
		return replacement, true
	}
	switch typed := value.(type) {
	case map[string]any:
		result := make(map[string]any, len(typed))
		changed := false
		for key, childValue := range typed {
			childPath := (*maskPathNode)(nil)
			if paths != nil {
				childPath = paths.children[key]
			}
			if childPath == nil && !maskByDefault {
				result[key] = childValue
				continue
			}
			maskedValue, childChanged := transformMaskedJSON(childValue, childPath, maskByDefault, replacement)
			result[key] = maskedValue
			changed = changed || childChanged
		}
		return result, changed
	case []any:
		result := make([]any, len(typed))
		changed := false
		for index, childValue := range typed {
			maskedValue, childChanged := transformMaskedJSON(childValue, paths, maskByDefault, replacement)
			result[index] = maskedValue
			changed = changed || childChanged
		}
		return result, changed
	default:
		if maskByDefault {
			return replacement, true
		}
		return value, false
	}
}
