package storage

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestSettingsRepository(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	defer store.Close()

	if err := store.SetSetting(ctx, "ui.theme", "compact"); err != nil {
		t.Fatalf("set setting: %v", err)
	}

	got, err := store.GetSetting(ctx, "ui.theme")
	if err != nil {
		t.Fatalf("get setting: %v", err)
	}
	if got != "compact" {
		t.Fatalf("unexpected setting value: %q", got)
	}
}

func TestAccessGroupRepository(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	defer store.Close()
	if err := store.UpsertAccessRole(ctx, AccessRole{ID: "topic-reader", Name: "Topic reader", Kind: "custom", Permissions: []AccessPermission{{Resource: "TOPIC", Action: "READ"}}}); err != nil {
		t.Fatalf("upsert access role: %v", err)
	}

	group := AccessGroup{
		ID:          "custom-ops",
		Name:        "Kafka Ops",
		Description: "Scoped operators",
		RoleBindings: []AccessRoleBinding{{
			RoleID:           "topic-reader",
			ClusterPatterns:  []string{"^prod$"},
			ResourcePatterns: []string{"^orders-.*$"},
		}},
	}
	if err := store.UpsertAccessGroup(ctx, group); err != nil {
		t.Fatalf("upsert access group: %v", err)
	}

	got, err := store.GetAccessGroup(ctx, group.ID)
	if err != nil {
		t.Fatalf("get access group: %v", err)
	}
	if got.Name != group.Name || got.Kind != accessGroupKindCustom || got.ReadOnly {
		t.Fatalf("unexpected access group: %#v", got)
	}
	if len(got.RoleBindings) != 1 || got.RoleBindings[0].RoleID != "topic-reader" || got.RoleBindings[0].ResourcePatterns[0] != "^orders-.*$" {
		t.Fatalf("unexpected role bindings: %#v", got.RoleBindings)
	}

	groups, err := store.ListAccessGroups(ctx)
	if err != nil {
		t.Fatalf("list access groups: %v", err)
	}
	if len(groups) != 1 || groups[0].ID != group.ID {
		t.Fatalf("unexpected access groups: %#v", groups)
	}

	if err := store.DeleteAccessGroup(ctx, group.ID); err != nil {
		t.Fatalf("delete access group: %v", err)
	}
	if _, err := store.GetAccessGroup(ctx, group.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected deleted access group to be missing, got %v", err)
	}
}

func TestAccessGroupRepositoryRejectsBuiltinGroupIDs(t *testing.T) {
	store := openTestStore(t)
	defer store.Close()

	err := store.UpsertAccessGroup(context.Background(), AccessGroup{
		ID:           "admin",
		Name:         "Admin",
		RoleBindings: []AccessRoleBinding{{RoleID: "admin"}},
	})
	if err == nil {
		t.Fatal("expected builtin group id to be rejected")
	}
}

func TestUserGroupAssignmentRepositoryKeepsMultipleGroupsPerPrincipal(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	defer store.Close()

	if err := assignUserGroup(ctx, store.db, UserGroupAssignment{
		PrincipalSource: "oidc",
		PrincipalID:     "user-1",
		GroupID:         "guest",
	}); err != nil {
		t.Fatalf("assign guest group: %v", err)
	}
	if err := assignUserGroup(ctx, store.db, UserGroupAssignment{
		PrincipalSource: "oidc",
		PrincipalID:     "user-1",
		GroupID:         "custom-ops",
	}); err != nil {
		t.Fatalf("assign custom group: %v", err)
	}

	assignments, err := store.ListUserGroupAssignments(ctx)
	if err != nil {
		t.Fatalf("list user group assignments: %v", err)
	}
	if len(assignments) != 2 {
		t.Fatalf("expected two assignments, got %#v", assignments)
	}
	if err := replaceUserGroupAssignments(ctx, store.db, "oidc", "user-1", []string{"user"}); err != nil {
		t.Fatalf("replace assignments: %v", err)
	}
	assignments, err = store.ListUserGroupAssignmentsForPrincipal(ctx, "oidc", "user-1")
	if err != nil || len(assignments) != 1 || assignments[0].GroupID != "user" {
		t.Fatalf("replaced assignments = %#v, err=%v", assignments, err)
	}
}

func TestDeleteAccessGroupWithAssignmentsFails(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	defer store.Close()
	if err := store.UpsertAccessRole(ctx, AccessRole{ID: "reader", Name: "Reader", Kind: "custom", Permissions: []AccessPermission{{Resource: "TOPIC", Action: "READ"}}}); err != nil {
		t.Fatalf("upsert access role: %v", err)
	}

	group := AccessGroup{
		ID:           "custom-ops",
		Name:         "Kafka Ops",
		RoleBindings: []AccessRoleBinding{{RoleID: "reader"}},
	}
	if err := store.UpsertAccessGroup(ctx, group); err != nil {
		t.Fatalf("upsert access group: %v", err)
	}
	if err := assignUserGroup(ctx, store.db, UserGroupAssignment{
		PrincipalSource: "oidc",
		PrincipalID:     "user-1",
		GroupID:         group.ID,
	}); err != nil {
		t.Fatalf("assign user group: %v", err)
	}

	if err := store.DeleteAccessGroup(ctx, group.ID); err == nil {
		t.Fatal("expected assigned group delete to fail")
	}
}

func TestIdentityPrincipalRepositoryTracksKnownOIDCUsers(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	defer store.Close()

	principal := IdentityPrincipal{Source: "oidc:test", ID: "subject-1", Username: "alice", Email: " Alice@Example.Test "}
	if err := store.UpsertIdentityPrincipal(ctx, principal); err != nil {
		t.Fatalf("upsert identity principal: %v", err)
	}
	principal.Username = "alice-renamed"
	if err := store.UpsertIdentityPrincipal(ctx, principal); err != nil {
		t.Fatalf("update identity principal: %v", err)
	}
	principals, err := store.ListIdentityPrincipals(ctx)
	if err != nil {
		t.Fatalf("list identity principals: %v", err)
	}
	if len(principals) != 1 || principals[0].Source != "oidc:test" || principals[0].ID != "subject-1" || principals[0].Username != "alice-renamed" || principals[0].Email != "alice@example.test" {
		t.Fatalf("unexpected identity principals: %#v", principals)
	}
	conflict := IdentityPrincipal{Source: "oidc:other", ID: "subject-2", Username: "other", Email: "ALICE@example.test"}
	if err := store.UpsertIdentityPrincipal(ctx, conflict); !errors.Is(err, ErrIdentityEmailConflict) {
		t.Fatalf("email collision error = %v", err)
	}
}

func TestIdentityPrincipalRepositoryOrdersTimestampChronologically(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	defer store.Close()

	base := time.Date(2026, 7, 10, 12, 0, 0, 0, time.UTC)
	for _, row := range []struct {
		id   string
		seen time.Time
	}{{id: "earlier", seen: base}, {id: "later", seen: base.Add(900 * time.Millisecond)}} {
		if _, err := store.DB().ExecContext(ctx, `
INSERT INTO identity_principals (principal_source, principal_id, username, email, created_at, last_seen_at)
VALUES ($1, $2, $3, $4, $5, $6)`, "oidc:test", row.id, row.id, row.id+"@example.test", base, row.seen); err != nil {
			t.Fatalf("insert principal %s: %v", row.id, err)
		}
	}
	principals, err := store.ListIdentityPrincipals(ctx)
	if err != nil {
		t.Fatalf("list principals: %v", err)
	}
	if len(principals) != 2 || principals[0].ID != "later" || principals[1].ID != "earlier" {
		t.Fatalf("principals are not in chronological order: %#v", principals)
	}
}

func TestAuditedClusterMutationRollsBackWhenAuditIsInvalid(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	defer store.Close()
	cluster := Cluster{ID: "atomic-audit", Name: "Atomic", BootstrapServers: "kafka:9092", KafkaVersion: "4.0.0", Enabled: true}

	if err := store.UpsertClusterWithAudit(ctx, cluster, AuditEvent{}); err == nil {
		t.Fatal("expected invalid audit event to fail")
	}
	if _, err := store.GetCluster(ctx, cluster.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("cluster was not rolled back after audit failure: %v", err)
	}
}

func TestAuditRepository(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	defer store.Close()

	event := AuditEvent{
		Timestamp:         time.Date(2026, 7, 8, 1, 2, 3, 0, time.UTC),
		PrincipalSource:   "oidc",
		PrincipalID:       "subject-1",
		PrincipalUsername: "alice",
		PrincipalEmail:    "alice@example.test",
		SessionID:         "audit-session-1",
		RequestID:         "request-1",
		RemoteAddress:     "192.0.2.10",
		EffectiveGroupID:  "admin",
		Capability:        "cluster.manage",
		DecisionCode:      "allowed",
		DecisionReason:    "capability granted",
		ClusterID:         "local",
		ClusterName:       "Local",
		Operation:         "cluster.test_connection",
		TargetType:        "cluster",
		TargetName:        "Local",
		RequestJSON:       `{"secret":"redacted"}`,
		Success:           true,
	}

	id, err := store.RecordAuditEvent(ctx, event)
	if err != nil {
		t.Fatalf("record audit event: %v", err)
	}
	if id == 0 {
		t.Fatal("expected non-zero audit event id")
	}

	events, err := store.ListAuditEvents(ctx, 10)
	if err != nil {
		t.Fatalf("list audit events: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("expected 1 audit event, got %d", len(events))
	}
	if events[0].Operation != event.Operation || !events[0].Success {
		t.Fatalf("unexpected audit event: %#v", events[0])
	}
	if events[0].PrincipalSource != "oidc" || events[0].PrincipalID != "subject-1" || events[0].PrincipalUsername != "alice" || events[0].PrincipalEmail != "alice@example.test" {
		t.Fatalf("unexpected stored audit principal: %#v", events[0])
	}
	if events[0].SessionID != "audit-session-1" || events[0].RequestID != "request-1" || events[0].EffectiveGroupID != "admin" || events[0].DecisionCode != "allowed" {
		t.Fatalf("unexpected stored audit context: %#v", events[0])
	}
}

func openTestStore(t *testing.T) *Store {
	t.Helper()
	dsn := postgresTestDSN(t)
	store, err := OpenDatabaseURL(context.Background(), dsn)
	if err != nil {
		t.Fatalf("open PostgreSQL test store: %v", err)
	}
	if _, err := store.DB().Exec(`
TRUNCATE TABLE
    operations,
    identity_principals,
    app_user_group_assignments,
    app_groups,
    app_roles,
    certificate_materials,
    kerberos_materials,
    kafka_secrets,
    clusters,
    audit_events,
    app_settings,
    saved_filters
RESTART IDENTITY CASCADE`); err != nil {
		_ = store.Close()
		t.Fatalf("reset PostgreSQL test store: %v", err)
	}
	return store
}

func TestDeleteClusterWithAuditCancelsRecoverableOperations(t *testing.T) {
	store := openTestStore(t)
	defer store.Close()
	ctx := context.Background()
	cluster := Cluster{ID: "delete-with-operation", Name: "Delete", BootstrapServers: "localhost:9092", KafkaVersion: "4.0.0", Enabled: true}
	if err := store.UpsertCluster(ctx, cluster); err != nil {
		t.Fatal(err)
	}
	record, _, err := store.CreateOperation(ctx, OperationRecord{
		ID: "delete-operation", PrincipalSource: "local-root", PrincipalID: "root",
		ClusterID: cluster.ID, ClusterName: cluster.Name, Operation: "topic.create", IdempotencyKey: "delete-operation",
	})
	if err != nil {
		t.Fatal(err)
	}
	record, err = store.UpdateOperation(ctx, record.ID, OperationRunning, "", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteClusterWithAudit(ctx, cluster.ID, AuditEvent{PrincipalSource: "local-root", PrincipalID: "root", Operation: "cluster.delete", Success: true}); err != nil {
		t.Fatal(err)
	}
	updated, err := store.GetOperation(ctx, record.ID)
	if err != nil {
		t.Fatal(err)
	}
	if updated.Status != OperationCancelled || !strings.Contains(updated.ErrorMessage, "cluster was deleted") || updated.CompletedAt.IsZero() {
		t.Fatalf("cancelled operation = %#v", updated)
	}
}
