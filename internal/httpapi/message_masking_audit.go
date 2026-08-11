package httpapi

import (
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/RootShell-coder/kafka-menu/internal/access"
)

type messageUnmaskAuditDetails struct {
	Partition int32 `json:"partition"`
	Limit     int   `json:"limit"`
}

func (s Server) recordMessageUnmaskAudit(r *http.Request, topic string, partition int32, limit int) error {
	if s.audit == nil {
		return fmt.Errorf("audit storage is unavailable")
	}
	cluster := s.activeCluster(r.Context()).Kafka
	event := s.newAuditEvent(r, s.currentPrincipal(r), access.CapabilityMessageUnmask, access.Target{ClusterID: cluster.ID, Topic: topic})
	event.ClusterID = cluster.ID
	event.ClusterName = cluster.Name
	event.Operation = "message.unmask"
	event.TargetType = "topic"
	event.TargetName = topic
	details, _ := json.Marshal(messageUnmaskAuditDetails{Partition: partition, Limit: limit})
	event.RequestJSON = string(details)
	event.Success = true
	_, err := s.audit.RecordAuditEvent(r.Context(), event)
	return err
}
