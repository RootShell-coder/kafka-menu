package access

const builtinRoleDefinitionVersion = 2

func BuiltinRoles() []Role {
	return []Role{
		builtinRole("admin", "admin", "All Kafka Menu application permissions", adminGrants()),
		builtinRole("reader", "reader", "Bounded read access to Kafka and platform resources", userGrants()),
		{ID: "no-roles", Name: "no-roles", Description: "Authenticated identity without application permissions", Builtin: true, ReadOnly: true, Version: builtinRoleDefinitionVersion},
	}
}

func builtinRole(id, name, description string, grants []CapabilityGrant) Role {
	seen := make(map[Permission]struct{}, len(grants))
	permissions := make([]Permission, 0, len(grants))
	for _, grant := range grants {
		permission, ok := PermissionForCapability(grant.Capability)
		if !ok {
			continue
		}
		if _, exists := seen[permission]; exists {
			continue
		}
		seen[permission] = struct{}{}
		permissions = append(permissions, permission)
	}
	SortPermissions(permissions)
	return Role{ID: id, Name: name, Description: description, Builtin: true, ReadOnly: true, Version: builtinRoleDefinitionVersion, Permissions: permissions}
}
