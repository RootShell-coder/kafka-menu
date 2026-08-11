package grpcapi

import (
	"context"
	"testing"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestAuditServiceListsAndFiltersEvents(t *testing.T) {
	store := &fakeAuditStore{events: []storage.AuditEvent{
		{
			ID:                1,
			Timestamp:         time.Date(2026, 7, 9, 12, 0, 0, 0, time.UTC),
			PrincipalSource:   "local",
			PrincipalID:       "operator",
			PrincipalUsername: "operator-name",
			SessionID:         "session-1",
			RequestID:         "request-1",
			EffectiveGroupID:  "admin",
			Capability:        "topic.view",
			DecisionCode:      "allowed",
			DecisionReason:    "capability granted",
			ClusterID:         "prod",
			ClusterName:       "Production",
			Operation:         "topic.describe",
			TargetType:        "topic",
			TargetName:        "orders",
			Success:           true,
		},
		{
			ID:              2,
			Timestamp:       time.Date(2026, 7, 9, 12, 1, 0, 0, time.UTC),
			PrincipalSource: "local",
			PrincipalID:     "operator",
			ClusterID:       "dev",
			Operation:       "topic.describe",
			Success:         false,
		},
	}}
	service := NewAuditService(AuditServiceOptions{Store: store})

	response, err := service.ListAuditEvents(context.Background(), ListAuditEventsRequest{
		Page:      PageRequest{PageSize: 10},
		ClusterID: "prod",
		Operation: "topic.describe",
		Principal: "local:operator",
	})
	if err != nil {
		t.Fatalf("list audit events: %v", err)
	}
	if store.lastLimit != 10 {
		t.Fatalf("limit = %d, want 10", store.lastLimit)
	}
	if response.Page.TotalSize != 1 || len(response.Events) != 1 {
		t.Fatalf("unexpected audit response: %#v", response)
	}
	event := response.Events[0]
	if event.ID != 1 || event.Timestamp == "" || event.Principal != "local:operator" {
		t.Fatalf("event not mapped: %#v", event)
	}
	if event.TargetType != "topic" || event.TargetName != "orders" {
		t.Fatalf("target not mapped: %#v", event)
	}
	if event.PrincipalUsername != "operator-name" || event.SessionID != "session-1" || event.RequestID != "request-1" || event.EffectiveGroupID != "admin" || event.Capability != "topic.view" || event.DecisionCode != "allowed" {
		t.Fatalf("structured audit identity not mapped: %#v", event)
	}
}
