package httpapi

import (
	"net/http"
	"sort"
	"strings"
	"time"
)

func (s Server) handleReassignments(w http.ResponseWriter, r *http.Request) {
	if !allowReadMethod(w, r) {
		return
	}
	response := ReassignmentsResponse{ServerTime: time.Now().UTC()}
	if !s.requireKafka(w, &response.ErrorMessage) {
		writeJSON(w, http.StatusOK, response)
		return
	}
	query, ok := parseListQuery(w, r, map[string]struct{}{"topic": {}, "partition": {}}, fieldSet("topic", "partition", "replicas", "adding_replicas", "removing_replicas", "progress_available", "progress_percent", "copied_bytes", "estimated_bytes", "progress_updated_at"), "topic")
	if !ok {
		return
	}
	ctx, cancel := query.context(r.Context())
	defer cancel()
	reassignments, err := s.kafka.ListPartitionReassignments(ctx, s.activeCluster(ctx).Kafka)
	if err != nil {
		response.ErrorMessage = err.Error()
		writeJSON(w, http.StatusOK, response)
		return
	}
	rows := reassignmentRows(reassignments)
	if query.Filter != "" {
		filtered := rows[:0]
		for _, row := range rows {
			if strings.Contains(strings.ToLower(row.Topic), query.Filter) {
				filtered = append(filtered, row)
			}
		}
		rows = filtered
	}
	sort.SliceStable(rows, func(i, j int) bool {
		comparison := 0
		if query.Sort == "partition" {
			comparison = int(rows[i].Partition - rows[j].Partition)
		} else {
			comparison = strings.Compare(rows[i].Topic, rows[j].Topic)
			if comparison == 0 {
				comparison = int(rows[i].Partition - rows[j].Partition)
			}
		}
		if query.Desc {
			return comparison > 0
		}
		return comparison < 0
	})
	response.Reassignments, response.Total, response.NextPageToken = pageSlice(rows, query)
	writeListJSON(w, http.StatusOK, response, "reassignments", query)
}
