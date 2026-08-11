package httpapi

import (
	"net/http"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

func (s Server) handleTopicDetail(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		s.handleTopicMutation(w, r)
		return
	}
	if !allowReadMethod(w, r) {
		return
	}
	response := TopicDetailResponse{ServerTime: time.Now().UTC()}
	if !s.requireKafka(w, &response.ErrorMessage) {
		writeJSON(w, http.StatusOK, response)
		return
	}
	name, ok := pathValue(w, r, "/api/v1/topics/", "topic name is required")
	if !ok {
		return
	}
	topics, err := s.kafka.DescribeTopics(r.Context(), s.activeCluster(r.Context()).Kafka, []string{name})
	if err != nil {
		if code, classified := kafka.ClassifyError(err); classified && code == kafka.ErrorCodeNotFound {
			writeAPIError(w, http.StatusNotFound, string(code), "topic was not found")
			return
		}
		response.ErrorMessage = err.Error()
		writeJSON(w, http.StatusOK, response)
		return
	}
	if len(topics) == 0 {
		writeAPIError(w, http.StatusNotFound, "not_found", "topic was not found")
		return
	}
	response.Topic = topicDetailRow(topics[0])
	writeJSON(w, http.StatusOK, response)
}
