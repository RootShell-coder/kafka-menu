package httpapi

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

const watchInterval = 30 * time.Second

func (s Server) handleWatchMetadata(w http.ResponseWriter, r *http.Request) {
	if !allowReadMethod(w, r) {
		return
	}
	prepareSSE(w)
	s.streamSSE(w, r, "metadata_snapshot", s.metadataSnapshot)
}

func (s Server) handleWatchAudit(w http.ResponseWriter, r *http.Request) {
	if !allowReadMethod(w, r) {
		return
	}
	limit := intQuery(r, "limit", 100, 1, 1000)
	prepareSSE(w)
	s.streamSSE(w, r, "audit_tail", func(ctx context.Context) any {
		return s.auditTail(ctx, limit)
	})
}

func (s Server) handleWatchOperations(w http.ResponseWriter, r *http.Request) {
	if !allowReadMethod(w, r) {
		return
	}
	prepareSSE(w)
	principal := s.currentPrincipal(r)
	clusterID := s.activeCluster(r.Context()).Kafka.ID
	s.streamSSE(w, r, "operation_progress", func(ctx context.Context) any {
		response := OperationProgressResponse{ServerTime: time.Now().UTC(), Operations: []DurableOperationRow{}}
		if s.operations == nil {
			response.Note = "durable operation storage is not configured"
			return response
		}
		records, err := s.operations.ListOperations(ctx, clusterID, principal.Source, principal.ID, 100)
		if err != nil {
			response.Note = "durable operations are temporarily unavailable"
			return response
		}
		for _, record := range records {
			response.Operations = append(response.Operations, durableOperationRow(record))
		}
		return response
	})
}

func (s Server) streamSSE(w http.ResponseWriter, r *http.Request, event string, build func(context.Context) any) {
	principal := s.currentPrincipal(r)
	ctx, unregister := s.watchers.Register(
		r.Context(), clusterSelectionSessionID(principal), principal.Source, principal.ID,
		s.activeCluster(r.Context()).Kafka.ID,
	)
	defer unregister()
	r = r.WithContext(ctx)
	if err := writeSSE(w, event, build(r.Context())); err != nil || onceQuery(r) {
		return
	}

	ticker := time.NewTicker(watchInterval)
	defer ticker.Stop()
	for {
		select {
		case <-r.Context().Done():
			if reason := watchInvalidationReason(r.Context()); reason != "" {
				_ = writeSSE(w, "session_context_invalidated", SessionContextInvalidatedResponse{
					ServerTime: time.Now().UTC(), Reason: reason,
				})
			}
			return
		case <-ticker.C:
			if reason := s.watcherSelectionInvalidation(r.Context()); reason != "" {
				_ = writeSSE(w, "session_context_invalidated", SessionContextInvalidatedResponse{
					ServerTime: time.Now().UTC(), Reason: reason,
				})
				return
			}
			if err := writeSSE(w, event, build(r.Context())); err != nil {
				return
			}
		}
	}
}

func (s Server) watcherSelectionInvalidation(ctx context.Context) string {
	pinned := s.activeCluster(ctx).Kafka.ID
	current, err := s.loadActiveCluster(ctx)
	if err != nil || current.Kafka.ID == "" {
		return WatchInvalidationClusterUnavailable
	}
	if current.Kafka.ID != pinned {
		return WatchInvalidationSelectionChanged
	}
	return ""
}

func (s Server) metadataSnapshot(ctx context.Context) any {
	active := s.activeCluster(ctx)
	cluster := active.Kafka
	response := MetadataSnapshotResponse{
		ServerTime:    time.Now().UTC(),
		ActiveCluster: clusterSummary(cluster),
		Capabilities:  s.capabilityState(ctx),
	}

	info, err := s.loadClusterInfo(ctx)
	if err != nil {
		response.ErrorMessage = err.Error()
		response.Metrics = fallbackMetrics(cluster)
		return response
	}
	response.Metrics = metricsFromClusterInfo(cluster, info)

	if s.kafka == nil {
		response.ErrorMessage = "kafka metadata service is not configured"
		return response
	}
	topics, err := s.kafka.ListTopics(ctx, cluster)
	if err != nil {
		response.ErrorMessage = err.Error()
		return response
	}
	response.Topics = topicRows(topics)
	response.TotalTopics = len(response.Topics)
	return response
}

func (s Server) auditTail(ctx context.Context, limit int) any {
	response := AuditTailResponse{ServerTime: time.Now().UTC()}
	if s.audit == nil {
		response.ErrorMessage = "audit store is not configured"
		return response
	}
	events, err := s.audit.ListAuditEvents(ctx, limit)
	if err != nil {
		response.ErrorMessage = err.Error()
		return response
	}
	response.Events = auditEventRows(events)
	response.Total = len(response.Events)
	return response
}

func auditEventRows(events []storage.AuditEvent) []AuditEventRow {
	rows := make([]AuditEventRow, 0, len(events))
	for _, event := range events {
		rows = append(rows, AuditEventRow{
			ID:                event.ID,
			Time:              event.Timestamp.UTC().Format(time.RFC3339),
			Cluster:           firstNonEmpty(event.ClusterName, event.ClusterID),
			Operation:         event.Operation,
			Target:            auditTarget(event),
			Result:            auditResult(event),
			Principal:         auditPrincipal(event),
			PrincipalSource:   event.PrincipalSource,
			PrincipalID:       event.PrincipalID,
			PrincipalUsername: event.PrincipalUsername,
			PrincipalEmail:    event.PrincipalEmail,
			SessionID:         event.SessionID,
			RequestID:         event.RequestID,
			RemoteAddress:     event.RemoteAddress,
			EffectiveGroupID:  event.EffectiveGroupID,
			Capability:        event.Capability,
			DecisionCode:      event.DecisionCode,
			DecisionReason:    event.DecisionReason,
			ErrorMessage:      event.ErrorMessage,
		})
	}
	return rows
}

func auditPrincipal(event storage.AuditEvent) string {
	return event.PrincipalSource + ":" + event.PrincipalID
}

func auditTarget(event storage.AuditEvent) string {
	if event.TargetType == "" {
		return event.TargetName
	}
	if event.TargetName == "" {
		return event.TargetType
	}
	return event.TargetType + ":" + event.TargetName
}

func auditResult(event storage.AuditEvent) string {
	if event.Success {
		return "success"
	}
	return "failure"
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

func onceQuery(r *http.Request) bool {
	value := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("once")))
	return value == "1" || value == "true" || value == "yes"
}

func intQuery(r *http.Request, key string, fallback, minValue, maxValue int) int {
	value := strings.TrimSpace(r.URL.Query().Get(key))
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return fallback
	}
	if parsed < minValue {
		return minValue
	}
	if parsed > maxValue {
		return maxValue
	}
	return parsed
}
