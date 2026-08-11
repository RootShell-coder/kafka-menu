package access

import (
	"path"
	"regexp"
	"strings"
)

type Target struct {
	ClusterID     string
	Resource      string
	Topic         string
	ConsumerGroup string
	SchemaSubject string
	KSQLDBObject  string
}

func (g CapabilityGrant) Matches(target Target) bool {
	return matchesStringScope(g.ClusterIDs, target.ClusterID) &&
		matchesRegexTarget(g.ClusterPatterns, target.ClusterID) &&
		matchesRegexTarget(g.ResourcePatterns, targetResource(target)) &&
		matchesPatternScope(g.TopicPatterns, target.Topic) &&
		matchesPatternScope(g.ConsumerGroupPatterns, target.ConsumerGroup) &&
		matchesPatternScope(g.SchemaSubjectPatterns, target.SchemaSubject) &&
		matchesPatternScope(g.KSQLDBObjectPatterns, target.KSQLDBObject)
}

func targetResource(target Target) string {
	for _, value := range []string{target.Resource, target.Topic, target.ConsumerGroup, target.SchemaSubject, target.KSQLDBObject} {
		if value != "" {
			return value
		}
	}
	return ""
}

func matchesRegexTarget(patterns []string, value string) bool {
	if len(patterns) == 0 {
		return true
	}
	for _, pattern := range patterns {
		if matched, err := regexp.MatchString(pattern, value); err == nil && matched {
			return true
		}
	}
	return false
}

func matchesStringScope(allowed []string, value string) bool {
	if len(allowed) == 0 {
		return true
	}
	value = strings.TrimSpace(value)
	for _, item := range allowed {
		if strings.TrimSpace(item) == value {
			return true
		}
	}
	return false
}

func matchesPatternScope(patterns []string, value string) bool {
	if len(patterns) == 0 {
		return true
	}
	value = strings.TrimSpace(value)
	for _, pattern := range patterns {
		if matchPattern(strings.TrimSpace(pattern), value) {
			return true
		}
	}
	return false
}

func matchPattern(pattern, value string) bool {
	if pattern == "" {
		return false
	}
	if pattern == "*" || pattern == value {
		return true
	}
	matched, err := path.Match(pattern, value)
	return err == nil && matched
}
