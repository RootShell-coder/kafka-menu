package main

import (
	"context"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func reconcileBuiltinAccessRoles(ctx context.Context, store *storage.Store) error {
	definitions := access.BuiltinRoles()
	roles := make([]storage.AccessRole, 0, len(definitions))
	for _, definition := range definitions {
		permissions := make([]storage.AccessPermission, 0, len(definition.Permissions))
		for _, permission := range definition.Permissions {
			permissions = append(permissions, storage.AccessPermission{Resource: string(permission.Resource), Action: string(permission.Action)})
		}
		roles = append(roles, storage.AccessRole{
			ID:                definition.ID,
			Name:              definition.Name,
			Description:       definition.Description,
			Kind:              "builtin",
			Permissions:       permissions,
			ReadOnly:          true,
			DefinitionVersion: definition.Version,
		})
	}
	return store.ReconcileBuiltinAccessRoles(ctx, roles)
}
