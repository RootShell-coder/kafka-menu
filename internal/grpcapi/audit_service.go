package grpcapi

import (
	"context"
	"fmt"

	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type AuditService struct {
	store AuditStore
}

type AuditServiceOptions struct {
	Store AuditStore
}

func NewAuditService(options AuditServiceOptions) AuditService {
	return AuditService{store: options.Store}
}

func (s AuditService) ListAuditEvents(ctx context.Context, request ListAuditEventsRequest) (ListAuditEventsResponse, error) {
	if s.store == nil {
		return ListAuditEventsResponse{}, fmt.Errorf("audit store is not configured")
	}
	limit := pageSize(request.Page, 100, 1000)
	events, err := s.store.ListAuditEvents(ctx, limit)
	if err != nil {
		return ListAuditEventsResponse{}, fmt.Errorf("list audit events: %w", err)
	}
	events = filterAuditEvents(events, request)
	return ListAuditEventsResponse{
		Events: auditEventsFromStorage(events),
		Page:   pageResponse(len(events)),
	}, nil
}

func filterAuditEvents(events []storage.AuditEvent, request ListAuditEventsRequest) []storage.AuditEvent {
	filtered := events[:0]
	for _, event := range events {
		if request.ClusterID != "" && event.ClusterID != request.ClusterID {
			continue
		}
		if request.Operation != "" && event.Operation != request.Operation {
			continue
		}
		if request.Principal != "" && auditPrincipalFromStorage(event) != request.Principal {
			continue
		}
		filtered = append(filtered, event)
	}
	return filtered
}
