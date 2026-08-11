package httpapi

import (
	"context"
	"net/http"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafkaconnect"
)

type kafkaConnectTopicsReader interface {
	ConnectorTopics(context.Context, kafkaconnect.Config, string) ([]string, error)
}

func (s Server) handleKafkaConnectorTopics(w http.ResponseWriter, r *http.Request, name string) {
	if !allowReadMethod(w, r) {
		return
	}
	reader, ok := s.connect.(kafkaConnectTopicsReader)
	if !ok {
		writeAPIError(w, http.StatusConflict, "connect_topics_unsupported", "connector topics API is not supported")
		return
	}
	topics, err := reader.ConnectorTopics(r.Context(), s.connectConfig(r.Context()), name)
	if err != nil {
		writeAPIError(w, http.StatusBadGateway, "connect_topics_failed", sanitizedOperationError(err))
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"server_time": time.Now().UTC(), "connector": name, "topics": topics, "total": len(topics)})
}
