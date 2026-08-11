package storage

import (
	"context"
	"errors"
	"testing"
)

func TestAccessRoleVersionHistoryRestoreAppendsAuditedVersion(t *testing.T) {
	store := openTestStore(t)
	defer store.Close()
	ctx := context.Background()
	role := AccessRole{ID: "history-reader", Name: "Reader v1", Kind: "custom", Permissions: []AccessPermission{{Resource: "TOPIC", Action: "READ"}}}
	if err := store.UpsertAccessRoleWithAudit(ctx, role, validAccessAudit("access.role.upsert")); err != nil {
		t.Fatal(err)
	}
	role.Name = "Reader v2"
	role.Permissions = append(role.Permissions, AccessPermission{Resource: "TOPIC_DATA", Action: "READ"})
	if err := store.UpsertAccessRoleWithAudit(ctx, role, validAccessAudit("access.role.upsert")); err != nil {
		t.Fatal(err)
	}
	versions, err := store.ListAccessRoleVersions(ctx, role.ID)
	if err != nil || len(versions) != 2 || versions[0].Version != 2 || versions[1].Name != "Reader v1" {
		t.Fatalf("versions=%#v err=%v", versions, err)
	}
	if err := store.RestoreAccessRoleVersionWithAudit(ctx, role.ID, 1, validAccessAudit("access.role.version.restore")); err != nil {
		t.Fatal(err)
	}
	restored, err := store.GetAccessRole(ctx, role.ID)
	if err != nil || restored.DefinitionVersion != 3 || restored.Name != "Reader v1" || len(restored.Permissions) != 1 {
		t.Fatalf("restored=%#v err=%v", restored, err)
	}
}

func TestAccessRoleMutationRollsBackDefinitionAndVersionWhenAuditFails(t *testing.T) {
	store := openTestStore(t)
	defer store.Close()
	ctx := context.Background()
	role := AccessRole{ID: "rollback-reader", Name: "Reader", Kind: "custom", Permissions: []AccessPermission{{Resource: "TOPIC", Action: "READ"}}}
	if err := store.UpsertAccessRoleWithAudit(ctx, role, AuditEvent{}); err == nil {
		t.Fatal("expected invalid audit event to fail")
	}
	if _, err := store.GetAccessRole(ctx, role.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("role mutation was not rolled back: %v", err)
	}
	versions, err := store.ListAccessRoleVersions(ctx, role.ID)
	if err != nil || len(versions) != 0 {
		t.Fatalf("version mutation was not rolled back: versions=%#v err=%v", versions, err)
	}
}

func TestAccessRoleOptimisticConcurrencyRejectsStaleEditor(t *testing.T) {
	store := openTestStore(t)
	defer store.Close()
	ctx := context.Background()
	role := AccessRole{ID: "concurrent-reader", Name: "Original", Kind: "custom", Permissions: []AccessPermission{{Resource: "TOPIC", Action: "READ"}}}
	if err := store.UpsertAccessRoleWithAudit(ctx, role, validAccessAudit("access.role.upsert")); err != nil {
		t.Fatal(err)
	}
	first, _ := store.GetAccessRole(ctx, role.ID)
	stale := first
	first.Name = "First editor"
	if err := store.UpsertAccessRoleWithAudit(ctx, first, validAccessAudit("access.role.upsert")); err != nil {
		t.Fatal(err)
	}
	stale.Name = "Stale editor"
	if err := store.UpsertAccessRoleWithAudit(ctx, stale, validAccessAudit("access.role.upsert")); !errors.Is(err, ErrAccessDefinitionConflict) {
		t.Fatalf("stale update error = %v", err)
	}
	stored, err := store.GetAccessRole(ctx, role.ID)
	if err != nil || stored.Name != "First editor" || stored.DefinitionVersion != 2 {
		t.Fatalf("stored=%#v err=%v", stored, err)
	}
}

func TestDeletedOIDCPrincipalCanBeCreatedAgainWithoutOldAssignments(t *testing.T) {
	store := openTestStore(t)
	defer store.Close()
	ctx := context.Background()
	principal := IdentityPrincipal{Source: "oidc:test", ID: "relogin", Username: "alice", Email: "alice@example.test"}
	if err := store.UpsertIdentityPrincipal(ctx, principal); err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteIdentityPrincipalWithAudit(ctx, principal.Source, principal.ID, validAccessAudit("access.principal.delete")); err != nil {
		t.Fatal(err)
	}
	principal.Username = "alice-after-login"
	if err := store.UpsertIdentityPrincipal(ctx, principal); err != nil {
		t.Fatalf("re-login upsert failed: %v", err)
	}
	stored, err := store.GetIdentityPrincipal(ctx, principal.Source, principal.ID)
	assignments, assignmentErr := store.ListUserGroupAssignmentsForPrincipal(ctx, principal.Source, principal.ID)
	if err != nil || assignmentErr != nil || stored.Username != "alice-after-login" || len(assignments) != 0 {
		t.Fatalf("principal=%#v assignments=%#v err=%v assignmentErr=%v", stored, assignments, err, assignmentErr)
	}
}

func validAccessAudit(operation string) AuditEvent {
	return AuditEvent{PrincipalSource: "local-root", PrincipalID: "root", EffectiveGroupID: "root", Capability: "user_admin.update", DecisionCode: "allowed", DecisionReason: "capability granted", Operation: operation, TargetType: "role", TargetName: "test", Success: true}
}
