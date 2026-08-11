package httpapi

import (
	"context"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafkaconnect"
)

type kafkaConnectorsResponse struct {
	ServerTime    time.Time                  `json:"server_time"`
	Connectors    []kafkaConnectConnectorRow `json:"connectors"`
	EndpointID    string                     `json:"endpoint_id,omitempty"`
	EndpointName  string                     `json:"endpoint_name,omitempty"`
	Total         int                        `json:"total"`
	NextPageToken string                     `json:"next_page_token,omitempty"`
	ErrorMessage  string                     `json:"error_message,omitempty"`
	Truncated     bool                       `json:"truncated,omitempty"`
}

type kafkaConnectPluginsResponse struct {
	ServerTime   time.Time             `json:"server_time"`
	Plugins      []kafkaconnect.Plugin `json:"plugins"`
	EndpointID   string                `json:"endpoint_id,omitempty"`
	EndpointName string                `json:"endpoint_name,omitempty"`
	ErrorMessage string                `json:"error_message,omitempty"`
}

type kafkaConnectWorkerResponse struct {
	ServerTime    time.Time                       `json:"server_time"`
	EndpointID    string                          `json:"endpoint_id,omitempty"`
	EndpointName  string                          `json:"endpoint_name,omitempty"`
	EndpointState string                          `json:"endpoint_state"`
	Info          *kafkaconnect.WorkerInfo        `json:"info,omitempty"`
	Capabilities  kafkaconnect.WorkerCapabilities `json:"capabilities"`
	ErrorMessage  string                          `json:"error_message,omitempty"`
}

type kafkaConnectWorkerReader interface {
	WorkerInfo(context.Context, kafkaconnect.Config) (kafkaconnect.WorkerInfo, error)
}

func (s Server) handleKafkaConnectors(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost {
		s.handleCreateKafkaConnector(w, r)
		return
	}
	if !allowReadMethod(w, r) {
		return
	}
	query, ok := parseListQuery(w, r, map[string]struct{}{"name": {}, "endpoint_name": {}, "type": {}, "state": {}}, fieldSet("name", "endpoint_id", "endpoint_name", "type", "state", "worker", "tasks"), "name")
	if !ok {
		return
	}
	ctx, cancel := query.context(r.Context())
	defer cancel()
	endpoint := s.activeCluster(ctx).ConnectEndpoint
	response := kafkaConnectorsResponse{ServerTime: time.Now().UTC(), Connectors: []kafkaConnectConnectorRow{}, EndpointID: endpoint.ID, EndpointName: endpoint.Name}
	if !s.requireKafkaConnect(ctx, &response.ErrorMessage) {
		writeJSON(w, http.StatusOK, response)
		return
	}
	snapshot, err := s.connect.ListConnectors(ctx, s.connectConfig(ctx))
	if err != nil {
		response.ErrorMessage = err.Error()
		writeJSON(w, http.StatusOK, response)
		return
	}
	rows := connectRows(snapshot.Connectors, endpoint)
	response.Truncated = snapshot.Truncated
	if query.Filter != "" {
		filtered := rows[:0]
		for _, row := range rows {
			if strings.Contains(strings.ToLower(strings.Join([]string{row.Name, row.Type, row.State}, "\x00")), query.Filter) {
				filtered = append(filtered, row)
			}
		}
		rows = filtered
	}
	sort.SliceStable(rows, func(i, j int) bool {
		value := func(row kafkaConnectConnectorRow) string {
			switch query.Sort {
			case "type":
				return row.Type
			case "endpoint_name":
				return row.EndpointName
			case "state":
				return row.State
			default:
				return row.Name
			}
		}
		left, right := strings.ToLower(value(rows[i])), strings.ToLower(value(rows[j]))
		if query.Desc {
			return left > right
		}
		return left < right
	})
	response.Connectors, response.Total, response.NextPageToken = pageSlice(rows, query)
	writeListJSON(w, http.StatusOK, response, "connectors", query)
}

func (s Server) handleKafkaConnectPlugins(w http.ResponseWriter, r *http.Request) {
	if !allowReadMethod(w, r) {
		return
	}
	endpoint := s.activeCluster(r.Context()).ConnectEndpoint
	response := kafkaConnectPluginsResponse{ServerTime: time.Now().UTC(), Plugins: []kafkaconnect.Plugin{}, EndpointID: endpoint.ID, EndpointName: endpoint.Name}
	if !s.requireKafkaConnect(r.Context(), &response.ErrorMessage) {
		writeJSON(w, http.StatusOK, response)
		return
	}
	plugins, err := s.connect.ListPlugins(r.Context(), s.connectConfig(r.Context()))
	if err != nil {
		response.ErrorMessage = err.Error()
	} else {
		response.Plugins = plugins
	}
	writeJSON(w, http.StatusOK, response)
}

func (s Server) handleKafkaConnectWorker(w http.ResponseWriter, r *http.Request) {
	if !allowReadMethod(w, r) {
		return
	}
	active := s.activeCluster(r.Context())
	response := kafkaConnectWorkerResponse{
		ServerTime: time.Now().UTC(), EndpointID: active.ConnectEndpoint.ID,
		EndpointName: active.ConnectEndpoint.Name, EndpointState: connectEndpointState(active.ConnectEndpoint.HealthStatus),
		Capabilities: kafkaconnect.CapabilitiesForVersion(""),
	}
	if !s.requireKafkaConnect(r.Context(), &response.ErrorMessage) {
		writeJSON(w, http.StatusOK, response)
		return
	}
	reader, ok := s.connect.(kafkaConnectWorkerReader)
	if !ok {
		response.ErrorMessage = "Kafka Connect worker discovery is not supported"
		writeJSON(w, http.StatusOK, response)
		return
	}
	info, err := reader.WorkerInfo(r.Context(), s.connectConfig(r.Context()))
	if err != nil {
		response.ErrorMessage = err.Error()
	} else {
		response.Info = &info
		response.Capabilities = kafkaconnect.CapabilitiesForVersion(info.Version)
	}
	writeJSON(w, http.StatusOK, response)
}

func connectEndpointState(state string) string {
	switch state {
	case "online", "offline":
		return state
	default:
		return "unknown"
	}
}
