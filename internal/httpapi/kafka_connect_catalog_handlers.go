package httpapi

import (
	"context"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/connectinstaller"
)

type kafkaConnectManagedPlugin struct {
	Owner             string `json:"owner"`
	Name              string `json:"name"`
	Version           string `json:"version"`
	Title             string `json:"title"`
	InstallCoordinate string `json:"install_coordinate"`
	Installed         bool   `json:"installed"`
	InstalledVersion  string `json:"installed_version"`
}

type kafkaConnectManagedVersion struct {
	Version string `json:"version"`
}

type kafkaConnectCatalogResponse struct {
	ServerTime    time.Time                   `json:"server_time"`
	Plugins       []kafkaConnectManagedPlugin `json:"plugins"`
	Total         int                         `json:"total"`
	NextPageToken string                      `json:"next_page_token,omitempty"`
	ErrorMessage  string                      `json:"error_message,omitempty"`
}

type kafkaConnectCatalogDetailResponse struct {
	ServerTime               time.Time                    `json:"server_time"`
	Plugin                   *kafkaConnectManagedPlugin   `json:"plugin,omitempty"`
	Versions                 []kafkaConnectManagedVersion `json:"versions"`
	WorkerVersion            string                       `json:"worker_version,omitempty"`
	Compatibility            string                       `json:"compatibility"`
	CompatibilityExplanation string                       `json:"compatibility_explanation"`
	ErrorMessage             string                       `json:"error_message,omitempty"`
}

func (s Server) handleKafkaConnectCatalog(w http.ResponseWriter, r *http.Request) {
	if !allowReadMethod(w, r) {
		return
	}
	query, ok := parseListQuery(w, r, fieldSet("title", "owner", "version"), fieldSet("owner", "name", "version", "title", "install_coordinate", "installed", "installed_version"), "title")
	if !ok {
		return
	}
	ctx, cancel := query.context(r.Context())
	defer cancel()
	components, err := s.managedConnectComponents(ctx)
	response := kafkaConnectCatalogResponse{ServerTime: time.Now().UTC(), Plugins: []kafkaConnectManagedPlugin{}}
	if err != nil {
		response.ErrorMessage = "Managed plugin inventory is unavailable"
		writeJSON(w, http.StatusOK, response)
		return
	}
	rows := managedPlugins(components, query.Filter)
	sortManagedPlugins(rows, query.Sort, query.Desc)
	response.Plugins, response.Total, response.NextPageToken = pageSlice(rows, query)
	writeListJSON(w, http.StatusOK, response, "plugins", query)
}

func (s Server) handleKafkaConnectCatalogPath(w http.ResponseWriter, r *http.Request) {
	parts, ok := splitEscapedPath(w, strings.TrimPrefix(r.URL.EscapedPath(), "/api/v1/kafka-connect/catalog/"))
	if !ok {
		return
	}
	if len(parts) == 4 && parts[2] == "install" && parts[3] == "preview" && r.Method == http.MethodPost {
		s.handlePreviewKafkaConnectPluginInstall(w, r, parts[0], parts[1])
		return
	}
	if len(parts) == 4 && parts[2] == "install" && parts[3] == "apply" && r.Method == http.MethodPost {
		s.handleApplyKafkaConnectPluginInstall(w, r, parts[0], parts[1])
		return
	}
	if len(parts) == 4 && parts[2] == "remove" && parts[3] == "preview" && r.Method == http.MethodPost {
		s.handlePreviewKafkaConnectPluginRemove(w, r, parts[0], parts[1])
		return
	}
	if len(parts) == 4 && parts[2] == "remove" && parts[3] == "apply" && r.Method == http.MethodPost {
		s.handleApplyKafkaConnectPluginRemove(w, r, parts[0], parts[1])
		return
	}
	if !allowReadMethod(w, r) {
		return
	}
	if len(parts) != 2 {
		writeAPIError(w, http.StatusNotFound, "managed_plugin_not_found", "managed plugin path must contain owner and name")
		return
	}
	component, found := s.findInstalledConnectComponent(r.Context(), parts[0], parts[1], "")
	if !found {
		writeAPIError(w, http.StatusNotFound, "managed_plugin_not_found", "managed plugin is not installed on the selected worker")
		return
	}
	plugin := managedPlugin(component)
	writeJSON(w, http.StatusOK, kafkaConnectCatalogDetailResponse{
		ServerTime: time.Now().UTC(), Plugin: &plugin,
		Versions: []kafkaConnectManagedVersion{{Version: component.Version}}, WorkerVersion: s.connectWorkerVersion(r.Context()),
		Compatibility: "installed", CompatibilityExplanation: "The managed plugin is installed on the selected Kafka Connect worker",
	})
}

func (s Server) connectWorkerVersion(ctx context.Context) string {
	reader, ok := s.connect.(kafkaConnectWorkerReader)
	if !ok || strings.TrimSpace(s.activeCluster(ctx).KafkaConnectURL) == "" {
		return ""
	}
	info, err := reader.WorkerInfo(ctx, s.connectConfig(ctx))
	if err != nil {
		return ""
	}
	return info.Version
}

func (s Server) managedConnectComponents(ctx context.Context) ([]connectinstaller.Component, error) {
	if s.connectPluginInstaller == nil {
		return nil, nil
	}
	connectURL := s.activeCluster(ctx).KafkaConnectURL
	if strings.TrimSpace(connectURL) == "" {
		return nil, nil
	}
	return s.connectPluginInstaller.List(ctx, connectURL)
}

func (s Server) installedConnectComponents(ctx context.Context) []connectinstaller.Component {
	components, _ := s.managedConnectComponents(ctx)
	return components
}

func managedPlugins(components []connectinstaller.Component, filter string) []kafkaConnectManagedPlugin {
	filter = strings.ToLower(strings.TrimSpace(filter))
	rows := make([]kafkaConnectManagedPlugin, 0, len(components))
	for _, component := range components {
		row := managedPlugin(component)
		if filter == "" || strings.Contains(strings.ToLower(row.Owner+"\x00"+row.Name+"\x00"+row.Version), filter) {
			rows = append(rows, row)
		}
	}
	return rows
}

func managedPlugin(component connectinstaller.Component) kafkaConnectManagedPlugin {
	return kafkaConnectManagedPlugin{
		Owner: component.Owner, Name: component.Name, Version: component.Version, Title: component.Name,
		InstallCoordinate: component.Owner + "/" + component.Name + ":" + component.Version,
		Installed:         true, InstalledVersion: component.Version,
	}
}

func sortManagedPlugins(rows []kafkaConnectManagedPlugin, field string, desc bool) {
	value := func(row kafkaConnectManagedPlugin) string {
		switch field {
		case "owner":
			return row.Owner
		case "version":
			return row.Version
		default:
			return row.Title
		}
	}
	sort.SliceStable(rows, func(i, j int) bool {
		left, right := strings.ToLower(value(rows[i])), strings.ToLower(value(rows[j]))
		if desc {
			return left > right
		}
		return left < right
	})
}
