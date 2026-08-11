package httpapi

import (
	"net/http"
	"time"
)

func (s Server) handleBootstrap(w http.ResponseWriter, r *http.Request) {
	if !allowReadMethod(w, r) {
		return
	}

	cluster := s.activeCluster(r.Context()).Kafka
	response := BootstrapResponse{
		Service:       "kafkamenu",
		Version:       s.version,
		ServerTime:    time.Now().UTC(),
		ActiveCluster: clusterSummary(cluster),
		Capabilities:  s.capabilityState(r.Context()),
		Navigation:    navigationItems(),
		Topics:        []TopicRow{},
		AuditEvents: []AuditEventRow{
			{Time: "runtime", Cluster: cluster.Name, Operation: "bootstrap.shell", Target: "web shell", Result: "success"},
		},
		APIStrategy: apiStrategy(),
	}
	response.Metrics = fallbackMetrics(cluster)
	writeJSON(w, http.StatusOK, response)
}
