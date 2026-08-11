package storage

import (
	"context"
	"errors"
	"testing"
)

func TestBuiltinRoleReconciliationIsVersionedAndImmutable(t *testing.T) {
	store := openTestStore(t)
	defer store.Close()
	ctx := context.Background()
	definition := AccessRole{ID: "versioned-admin", Name: "Admin", Description: "v1", Kind: "builtin", ReadOnly: true, DefinitionVersion: 1, Permissions: []AccessPermission{{Resource: "TOPIC", Action: "READ"}}}
	if err := store.ReconcileBuiltinAccessRoles(ctx, []AccessRole{definition}); err != nil {
		t.Fatal(err)
	}
	definition.Description = "v2"
	definition.DefinitionVersion = 2
	definition.Permissions = append(definition.Permissions, AccessPermission{Resource: "TOPIC", Action: "CREATE"})
	if err := store.ReconcileBuiltinAccessRoles(ctx, []AccessRole{definition}); err != nil {
		t.Fatal(err)
	}
	stored, err := store.GetAccessRole(ctx, definition.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.DefinitionVersion != 2 || stored.Description != "v2" || len(stored.Permissions) != 2 {
		t.Fatalf("reconciled role = %#v", stored)
	}
	if err := store.UpsertAccessRole(ctx, AccessRole{ID: definition.ID, Name: "Changed", Kind: "custom"}); !errors.Is(err, ErrAccessRoleImmutable) {
		t.Fatalf("builtin role mutation error = %v", err)
	}
	older := definition
	older.Description = "downgraded"
	older.DefinitionVersion = 1
	if err := store.ReconcileBuiltinAccessRoles(ctx, []AccessRole{older}); err != nil {
		t.Fatal(err)
	}
	stored, err = store.GetAccessRole(ctx, definition.ID)
	if err != nil || stored.DefinitionVersion != 2 || stored.Description != "v2" {
		t.Fatalf("builtin role was downgraded: %#v, %v", stored, err)
	}
}

func TestArchivedRoleKeepsExistingBindingButRejectsNewBinding(t *testing.T) {
	store := openTestStore(t)
	defer store.Close()
	ctx := context.Background()
	role := AccessRole{ID: "archive-me", Name: "Archive me", Kind: "custom", Permissions: []AccessPermission{{Resource: "TOPIC", Action: "READ"}}}
	if err := store.UpsertAccessRole(ctx, role); err != nil {
		t.Fatal(err)
	}
	existing := AccessGroup{ID: "existing-binding", Name: "Existing", Kind: "custom", RoleBindings: []AccessRoleBinding{{RoleID: role.ID}}}
	if err := store.UpsertAccessGroup(ctx, existing); err != nil {
		t.Fatal(err)
	}
	if err := archiveAccessRole(ctx, store.db, role.ID); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertAccessGroup(ctx, existing); err != nil {
		t.Fatalf("preserve existing archived binding: %v", err)
	}
	newGroup := AccessGroup{ID: "new-binding", Name: "New", Kind: "custom", RoleBindings: []AccessRoleBinding{{RoleID: role.ID}}}
	if err := store.UpsertAccessGroup(ctx, newGroup); err == nil {
		t.Fatal("new archived role binding was accepted")
	}
	if err := store.DeleteAccessRole(ctx, role.ID); !errors.Is(err, ErrAccessRoleInUse) {
		t.Fatalf("delete bound archived role error = %v", err)
	}
}
