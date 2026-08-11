package httpapi

import (
	"net/http"
	"time"
)

type brokerRefreshResponse struct {
	ServerTime time.Time `json:"server_time"`
	Accepted   bool      `json:"accepted"`
}

func (s Server) handleBrokerRefresh(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}
	clusterID := s.activeCluster(r.Context()).Kafka.ID
	if s.brokerRefresh == nil || clusterID == "" {
		writeAPIError(w, http.StatusServiceUnavailable, "broker_monitor_unavailable", "broker monitor is unavailable")
		return
	}
	s.brokerRefresh.Trigger(clusterID)
	writeJSON(w, http.StatusAccepted, brokerRefreshResponse{ServerTime: time.Now().UTC(), Accepted: true})
}
