package storage

import "strings"

func normalizeAccessRoleBindings(bindings []AccessRoleBinding) []AccessRoleBinding {
	result := make([]AccessRoleBinding, 0, len(bindings))
	for _, binding := range bindings {
		binding.RoleID = strings.TrimSpace(binding.RoleID)
		binding.ClusterPatterns = normalizedUniqueStrings(binding.ClusterPatterns)
		binding.ResourcePatterns = normalizedUniqueStrings(binding.ResourcePatterns)
		result = append(result, binding)
	}
	return result
}

func normalizedUniqueStrings(values []string) []string {
	result := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, exists := seen[value]; exists {
			continue
		}
		seen[value] = struct{}{}
		result = append(result, value)
	}
	return result
}
