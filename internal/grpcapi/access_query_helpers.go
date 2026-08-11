package grpcapi

import (
	"sort"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func matchesAccessRole(role AccessRole, filter string) bool {
	query := strings.ToLower(strings.TrimSpace(filter))
	if query == "" {
		return true
	}
	values := []string{role.ID, role.Name, role.Description, role.Kind}
	for _, permission := range role.Permissions {
		values = append(values, permission.Resource, permission.Action)
	}
	return containsFold(values, query)
}

func filterAccessGroups(groups []AccessGroup, filter string) []AccessGroup {
	query := strings.ToLower(strings.TrimSpace(filter))
	if query == "" {
		return groups
	}
	result := groups[:0]
	for _, group := range groups {
		values := []string{group.ID, group.Name, group.Description, group.Kind, group.OwnerSource, group.OwnerID}
		for _, binding := range group.RoleBindings {
			values = append(values, binding.RoleID)
		}
		if containsFold(values, query) {
			result = append(result, group)
		}
	}
	return result
}

func matchesAccessUser(user AccessUser, filter string) bool {
	query := strings.ToLower(strings.TrimSpace(filter))
	if query == "" {
		return true
	}
	return containsFold(append([]string{user.PrincipalSource, user.PrincipalID, user.Username, user.Email}, user.GroupIDs...), query)
}

func containsFold(values []string, lowerQuery string) bool {
	for _, value := range values {
		if strings.Contains(strings.ToLower(value), lowerQuery) {
			return true
		}
	}
	return false
}

func sortAccessRoles(rows []AccessRole, value string) {
	field, descending := sortField(value, "name")
	sort.SliceStable(rows, func(i, j int) bool {
		left, right := rows[i].Name, rows[j].Name
		if field == "id" {
			left, right = rows[i].ID, rows[j].ID
		}
		if field == "version" {
			if descending {
				return rows[i].DefinitionVersion > rows[j].DefinitionVersion
			}
			return rows[i].DefinitionVersion < rows[j].DefinitionVersion
		}
		return orderedStrings(left, right, descending)
	})
}

func sortAccessGroups(rows []AccessGroup, value string) {
	field, descending := sortField(value, "name")
	sort.SliceStable(rows, func(i, j int) bool {
		left, right := rows[i].Name, rows[j].Name
		if field == "id" {
			left, right = rows[i].ID, rows[j].ID
		}
		return orderedStrings(left, right, descending)
	})
}

func sortAccessUsers(rows []AccessUser, value string) {
	field, descending := sortField(value, "email")
	sort.SliceStable(rows, func(i, j int) bool {
		left, right := rows[i].Email, rows[j].Email
		switch field {
		case "username":
			left, right = rows[i].Username, rows[j].Username
		case "id":
			left, right = rows[i].PrincipalID, rows[j].PrincipalID
		}
		return orderedStrings(left, right, descending)
	})
}

func sortField(value, fallback string) (string, bool) {
	parts := strings.Fields(strings.ToLower(value))
	if len(parts) == 0 {
		return fallback, false
	}
	return parts[0], len(parts) > 1 && parts[1] == "desc"
}

func orderedStrings(left, right string, descending bool) bool {
	left, right = strings.ToLower(left), strings.ToLower(right)
	if descending {
		return left > right
	}
	return left < right
}

func assignmentGroupIDs(assignments []storage.UserGroupAssignment) map[string][]string {
	groups := map[string][]string{}
	for _, assignment := range assignments {
		key := assignment.PrincipalSource + "\x00" + assignment.PrincipalID
		groups[key] = append(groups[key], assignment.GroupID)
	}
	for key := range groups {
		sort.Strings(groups[key])
	}
	return groups
}

func accessUserFromStorage(principal storage.IdentityPrincipal, groups []string) AccessUser {
	return AccessUser{PrincipalSource: principal.Source, PrincipalID: principal.ID, Username: principal.Username, Email: principal.Email, GroupIDs: groups, CreatedAt: principal.CreatedAt, LastSeenAt: principal.LastSeenAt}
}

func accessTargetForPermission(resource access.Resource, clusterID, name string) access.Target {
	target := access.Target{ClusterID: strings.TrimSpace(clusterID), Resource: strings.TrimSpace(name)}
	switch resource {
	case access.ResourceTopic, access.ResourceTopicData:
		target.Topic = target.Resource
	case access.ResourceConsumerGroup:
		target.ConsumerGroup = target.Resource
	case access.ResourceSchema:
		target.SchemaSubject = target.Resource
	case access.ResourceKSQLDB:
		target.KSQLDBObject = target.Resource
	}
	return target
}

func applyAccessRoleFieldMask(role *AccessRole, mask []string) {
	if len(mask) == 0 {
		return
	}
	keep := fieldSet(mask)
	if !keep["name"] {
		role.Name = ""
	}
	if !keep["description"] {
		role.Description = ""
	}
	if !keep["kind"] {
		role.Kind = ""
	}
	if !keep["readonly"] {
		role.ReadOnly = false
	}
	if !keep["permissions"] {
		role.Permissions = nil
	}
	if !keep["definition_version"] {
		role.DefinitionVersion = 0
	}
	if !keep["archived_at"] {
		role.ArchivedAt = ""
	}
}

func applyAccessGroupFieldMask(group *AccessGroup, mask []string) {
	if len(mask) == 0 {
		return
	}
	keep := fieldSet(mask)
	if !keep["name"] {
		group.Name = ""
	}
	if !keep["description"] {
		group.Description = ""
	}
	if !keep["kind"] {
		group.Kind = ""
	}
	if !keep["owner_source"] {
		group.OwnerSource = ""
	}
	if !keep["owner_id"] {
		group.OwnerID = ""
	}
	if !keep["readonly"] {
		group.ReadOnly = false
	}
	if !keep["local_only"] {
		group.LocalOnly = false
	}
	if !keep["definition_version"] {
		group.DefinitionVersion = 0
	}
	if !keep["role_bindings"] {
		group.RoleBindings = nil
	}
}

func applyAccessUserFieldMask(user *AccessUser, mask []string) {
	if len(mask) == 0 {
		return
	}
	keep := fieldSet(mask)
	if !keep["username"] {
		user.Username = ""
	}
	if !keep["email"] {
		user.Email = ""
	}
	if !keep["group_ids"] {
		user.GroupIDs = nil
	}
	if !keep["created_at"] {
		user.CreatedAt = time.Time{}
	}
	if !keep["last_seen_at"] {
		user.LastSeenAt = time.Time{}
	}
}

func fieldSet(mask []string) map[string]bool {
	result := make(map[string]bool, len(mask))
	for _, field := range mask {
		result[strings.TrimSpace(field)] = true
	}
	return result
}
