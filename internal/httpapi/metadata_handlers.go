package httpapi

import (
	"net/http"
	"sort"
	"strings"
	"time"
)

func (s Server) handleOverview(w http.ResponseWriter, r *http.Request) {
	if !allowReadMethod(w, r) {
		return
	}

	cluster := s.activeCluster(r.Context()).Kafka
	response := OverviewResponse{
		ServerTime:    time.Now().UTC(),
		ActiveCluster: clusterSummary(cluster),
		Capabilities:  s.capabilityState(r.Context()),
	}

	info, err := s.loadClusterInfo(r.Context())
	if err != nil {
		response.ErrorMessage = err.Error()
		response.Metrics = fallbackMetrics(cluster)
		writeJSON(w, http.StatusOK, response)
		return
	}

	response.Metrics = metricsFromClusterInfo(cluster, info)
	writeJSON(w, http.StatusOK, response)
}

func (s Server) handleTopics(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost {
		s.handleCreateTopic(w, r)
		return
	}
	if !allowReadMethod(w, r) {
		return
	}

	response := TopicsResponse{
		ServerTime: time.Now().UTC(),
	}
	query, ok := parseListQuery(w, r, map[string]struct{}{"name": {}, "partitions": {}, "replication": {}, "internal": {}, "cleanup": {}, "retention": {}}, fieldSet("name", "partitions", "replication_factor", "internal", "cleanup_policy", "retention"), "name")
	if !ok {
		return
	}
	ctx, cancel := query.context(r.Context())
	defer cancel()

	if s.kafka == nil {
		response.ErrorMessage = "kafka metadata service is not configured"
		writeJSON(w, http.StatusOK, response)
		return
	}

	topics, err := s.kafka.ListTopics(ctx, s.activeCluster(ctx).Kafka)
	if err != nil {
		response.ErrorMessage = err.Error()
		writeJSON(w, http.StatusOK, response)
		return
	}

	rows := topicRows(topics)
	if query.Filter != "" {
		filtered := make([]TopicRow, 0, len(rows))
		for _, row := range rows {
			if strings.Contains(strings.ToLower(strings.Join([]string{row.Name, row.CleanupPolicy, row.Retention}, "\x00")), query.Filter) {
				filtered = append(filtered, row)
			}
		}
		rows = filtered
	}
	sort.SliceStable(rows, func(i, j int) bool {
		comparison := 0
		switch query.Sort {
		case "partitions":
			comparison = rows[i].Partitions - rows[j].Partitions
		case "replication":
			comparison = rows[i].ReplicationFactor - rows[j].ReplicationFactor
		case "internal":
			if rows[i].Internal != rows[j].Internal {
				if rows[i].Internal {
					comparison = 1
				} else {
					comparison = -1
				}
			}
		case "cleanup":
			comparison = strings.Compare(rows[i].CleanupPolicy, rows[j].CleanupPolicy)
		case "retention":
			comparison = strings.Compare(rows[i].Retention, rows[j].Retention)
		default:
			comparison = strings.Compare(rows[i].Name, rows[j].Name)
		}
		if query.Desc {
			return comparison > 0
		}
		return comparison < 0
	})
	response.Topics, response.Total, response.NextPageToken = pageSlice(rows, query)
	writeListJSON(w, http.StatusOK, response, "topics", query)
}
