package httpapi

import (
	"strings"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type AccessGroupRequest struct {
	ID           string           `json:"id"`
	Version      int              `json:"version,omitempty"`
	Name         string           `json:"name"`
	Description  string           `json:"description"`
	RoleBindings []RoleBindingRow `json:"role_bindings"`
}

type AccessRoleRequest struct {
	ID          string          `json:"id"`
	Version     int             `json:"version,omitempty"`
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Permissions []PermissionRow `json:"permissions"`
}
type UserGroupsRequest struct {
	GroupIDs []string `json:"group_ids"`
}

func capabilityRows(infos []access.CapabilityInfo) []CapabilityRow {
	rows := make([]CapabilityRow, 0, len(infos))
	for _, info := range infos {
		permission, _ := access.PermissionForCapability(info.Capability)
		descriptor := access.DescribePermission(permission)
		rows = append(rows, CapabilityRow{
			Name:                    string(info.Capability),
			Description:             info.Description,
			RequiresWritableCluster: info.RequiresWritableCluster,
			Dangerous:               info.Dangerous,
			Resource:                string(permission.Resource),
			Action:                  string(permission.Action),
			Category:                descriptor.Category,
			ResourceLabel:           descriptor.ResourceLabel,
			ActionLabel:             descriptor.ActionLabel,
		})
	}
	return rows
}

func groupRows(groups []access.Group) []GroupRow {
	rows := make([]GroupRow, 0, len(groups))
	for _, group := range groups {
		rows = append(rows, groupRow(group))
	}
	return rows
}

func groupRow(group access.Group) GroupRow {
	return GroupRow{
		ID:           string(group.ID),
		Name:         group.Name,
		Description:  group.Description,
		Kind:         string(group.Kind),
		OwnerSource:  group.OwnerSource,
		OwnerID:      group.OwnerID,
		ReadOnly:     group.ReadOnly,
		LocalOnly:    group.LocalOnly,
		Version:      group.DefinitionVersion,
		Capabilities: grantRows(group.Grants),
		RoleBindings: roleBindingRows(group.RoleBindings),
	}
}

func grantRows(grants []access.CapabilityGrant) []CapabilityGrantRow {
	rows := make([]CapabilityGrantRow, 0, len(grants))
	for _, grant := range grants {
		rows = append(rows, CapabilityGrantRow{
			Capability:            string(grant.Capability),
			ClusterIDs:            append([]string(nil), grant.ClusterIDs...),
			TopicPatterns:         append([]string(nil), grant.TopicPatterns...),
			ConsumerGroupPatterns: append([]string(nil), grant.ConsumerGroupPatterns...),
			SchemaSubjectPatterns: append([]string(nil), grant.SchemaSubjectPatterns...),
			KSQLDBObjectPatterns:  append([]string(nil), grant.KSQLDBObjectPatterns...),
		})
	}
	return rows
}

func effectiveCapabilityRows(effective access.EffectiveAccess, policy access.ClusterPolicy, target access.Target) []EffectiveCapabilityRow {
	catalog := access.CapabilityCatalog()
	rows := make([]EffectiveCapabilityRow, 0, len(catalog))
	for _, info := range catalog {
		decision := effective.Evaluate(access.EvaluationRequest{
			Capability:    info.Capability,
			Target:        target,
			ClusterPolicy: policy,
		})
		rows = append(rows, EffectiveCapabilityRow{
			Name:    string(info.Capability),
			Granted: effective.Has(info.Capability),
			Allowed: decision.Allowed,
			Code:    decision.Code,
			Reason:  decision.Reason,
		})
	}
	return rows
}

func storageAccessGroup(group storage.AccessGroup) access.Group {
	return access.Group{
		ID:                access.GroupID(group.ID),
		Name:              group.Name,
		Description:       group.Description,
		Kind:              access.GroupKindCustom,
		OwnerSource:       group.OwnerSource,
		OwnerID:           group.OwnerID,
		ReadOnly:          group.ReadOnly,
		LocalOnly:         false,
		DefinitionVersion: group.DefinitionVersion,
		RoleBindings:      storageAccessRoleBindings(group.RoleBindings),
	}
}

func roleBindingRows(bindings []access.RoleBinding) []RoleBindingRow {
	rows := make([]RoleBindingRow, 0, len(bindings))
	for _, binding := range bindings {
		rows = append(rows, RoleBindingRow{RoleID: binding.RoleID, ClusterPatterns: append([]string(nil), binding.ClusterPatterns...), ResourcePatterns: append([]string(nil), binding.ResourcePatterns...)})
	}
	return rows
}

func storageAccessRoleBindings(bindings []storage.AccessRoleBinding) []access.RoleBinding {
	rows := make([]access.RoleBinding, 0, len(bindings))
	for _, binding := range bindings {
		rows = append(rows, access.RoleBinding{RoleID: binding.RoleID, ClusterPatterns: append([]string(nil), binding.ClusterPatterns...), ResourcePatterns: append([]string(nil), binding.ResourcePatterns...)})
	}
	return rows
}

func storageGroupFromRequest(request AccessGroupRequest, pathID string) storage.AccessGroup {
	id := strings.TrimSpace(request.ID)
	if pathID != "" {
		id = pathID
	}
	return storage.AccessGroup{
		ID:                id,
		Name:              strings.TrimSpace(request.Name),
		Description:       strings.TrimSpace(request.Description),
		Kind:              "custom",
		RoleBindings:      storageRoleBindingsFromRows(request.RoleBindings),
		DefinitionVersion: request.Version,
	}
}

func storageRoleBindingsFromRows(rows []RoleBindingRow) []storage.AccessRoleBinding {
	bindings := make([]storage.AccessRoleBinding, 0, len(rows))
	for _, row := range rows {
		bindings = append(bindings, storage.AccessRoleBinding{RoleID: strings.TrimSpace(row.RoleID), ClusterPatterns: trimStrings(row.ClusterPatterns), ResourcePatterns: trimStrings(row.ResourcePatterns)})
	}
	return bindings
}

func roleRow(role storage.AccessRole) RoleRow {
	permissions := make([]PermissionRow, 0, len(role.Permissions))
	for _, permission := range role.Permissions {
		permissions = append(permissions, PermissionRow{Resource: permission.Resource, Action: permission.Action})
	}
	return RoleRow{ID: role.ID, Name: role.Name, Description: role.Description, Kind: role.Kind, ReadOnly: role.ReadOnly, Version: role.DefinitionVersion, ArchivedAt: role.ArchivedAt, Permissions: permissions}
}

func storageRoleFromRequest(request AccessRoleRequest, pathID string) storage.AccessRole {
	id := strings.TrimSpace(request.ID)
	if pathID != "" {
		id = pathID
	}
	permissions := make([]storage.AccessPermission, 0, len(request.Permissions))
	for _, permission := range request.Permissions {
		permissions = append(permissions, storage.AccessPermission{Resource: strings.TrimSpace(permission.Resource), Action: strings.TrimSpace(permission.Action)})
	}
	return storage.AccessRole{ID: id, Name: strings.TrimSpace(request.Name), Description: strings.TrimSpace(request.Description), Kind: "custom", DefinitionVersion: request.Version, Permissions: permissions}
}

func trimStrings(values []string) []string {
	trimmed := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value != "" {
			trimmed = append(trimmed, value)
		}
	}
	return trimmed
}
