package httpapi

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func (s Server) handleBrokers(w http.ResponseWriter, r *http.Request) {
	if !allowReadMethod(w, r) {
		return
	}
	response := BrokersResponse{ServerTime: time.Now().UTC()}
	cluster := s.activeCluster(r.Context()).Kafka
	brokers, metrics, err := s.storedBrokerTopology(r.Context(), cluster.ID)
	if err != nil {
		response.ErrorMessage = "broker topology storage is unavailable"
		writeJSON(w, http.StatusOK, response)
		return
	}
	response.ControllerID = storedControllerID(brokers)
	response.Brokers = brokerRows(brokers, metrics)
	if snapshots, ok := s.clusters.(interface {
		GetClusterCapabilitySnapshot(context.Context, string) (storage.ClusterCapabilitySnapshot, error)
	}); ok {
		if snapshot, snapshotErr := snapshots.GetClusterCapabilitySnapshot(r.Context(), cluster.ID); snapshotErr == nil {
			var profiles []kafka.BrokerCapabilityProfile
			if json.Unmarshal(snapshot.ProfilesJSON, &profiles) == nil {
				byID := make(map[int32]kafka.BrokerCapabilityProfile, len(profiles))
				for _, profile := range profiles {
					byID[profile.BrokerID] = profile
				}
				for i := range response.Brokers {
					profile := byID[response.Brokers[i].ID]
					response.Brokers[i].APIProfileError = profile.Error
					for _, api := range profile.APIs {
						response.Brokers[i].APIProfile = append(response.Brokers[i].APIProfile, KafkaAPIVersionRow{BrokerID: api.BrokerID, APIKey: api.APIKey, APIName: api.APIName, MinVersion: api.MinVersion, MaxVersion: api.MaxVersion})
					}
				}
			}
		}
	}
	response.Total = len(response.Brokers)
	writeJSON(w, http.StatusOK, response)
}

func (s Server) storeBrokerTopology(ctx context.Context, clusterID string, brokers []kafka.Broker) {
	if s.brokerTopology == nil || clusterID == "" {
		return
	}
	entries := make([]storage.BrokerTopologyEntry, 0, len(brokers))
	for _, broker := range brokers {
		var checkedAt *time.Time
		if !broker.CheckedAt.IsZero() {
			value := broker.CheckedAt.UTC()
			checkedAt = &value
		}
		entries = append(entries, storage.BrokerTopologyEntry{
			BrokerID: broker.ID, Address: broker.Addr, Host: broker.Host, Port: broker.Port, Rack: broker.Rack, Controller: broker.Controller,
			StatusKnown: !broker.StatusStale, Connected: broker.Connected, LatencyAvailable: broker.LatencyAvailable,
			LatencyMilliseconds: broker.Latency.Milliseconds(), ConnectionError: broker.ConnectionError, CheckedAt: checkedAt,
		})
	}
	_ = s.brokerTopology.ReplaceBrokerTopology(ctx, clusterID, entries)
}

func (s Server) storedBrokerTopology(ctx context.Context, clusterID string) ([]kafka.Broker, []kafka.BrokerReplicaMetrics, error) {
	if s.brokerTopology == nil || clusterID == "" {
		return nil, nil, nil
	}
	lookupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	entries, err := s.brokerTopology.GetBrokerTopology(lookupCtx, clusterID)
	if err != nil {
		return nil, nil, err
	}
	brokers := make([]kafka.Broker, 0, len(entries))
	metrics := make([]kafka.BrokerReplicaMetrics, 0, len(entries))
	for _, entry := range entries {
		broker := kafka.Broker{
			ID: entry.BrokerID, Addr: entry.Address, Host: entry.Host, Port: entry.Port, Rack: entry.Rack, Controller: entry.Controller,
			StatusStale: !entry.StatusKnown, Connected: entry.Connected, LatencyAvailable: entry.LatencyAvailable,
			Latency: time.Duration(entry.LatencyMilliseconds) * time.Millisecond, ConnectionError: entry.ConnectionError,
		}
		if entry.CheckedAt != nil {
			broker.CheckedAt = entry.CheckedAt.UTC()
		}
		brokers = append(brokers, broker)
		if entry.MetricsAvailable || entry.LeadershipAvailable {
			metrics = append(metrics, kafka.BrokerReplicaMetrics{
				BrokerID: entry.BrokerID, MetricsAvailable: entry.MetricsAvailable, LogDirectoryCount: entry.LogDirectoryCount,
				ReplicaCount: entry.ReplicaCount, LaggingReplicaCount: entry.LaggingReplicaCount,
				FutureReplicaCount: entry.FutureReplicaCount, TotalOffsetLag: entry.TotalOffsetLag,
				MaxOffsetLag: entry.MaxOffsetLag, ReplicaSizeBytes: entry.ReplicaSizeBytes,
				TotalBytes: entry.TotalBytes, UsableBytes: entry.UsableBytes,
				LeadershipAvailable: entry.LeadershipAvailable, LeaderCount: entry.LeaderCount,
				PreferredLeaderCount: entry.PreferredLeaderCount,
			})
			if entry.MetricsCheckedAt != nil {
				metrics[len(metrics)-1].CheckedAt = entry.MetricsCheckedAt.UTC()
			}
			if entry.LeadershipCheckedAt != nil {
				metrics[len(metrics)-1].LeadershipCheckedAt = entry.LeadershipCheckedAt.UTC()
			}
		}
	}
	return brokers, metrics, nil
}

func storedControllerID(brokers []kafka.Broker) int32 {
	for _, broker := range brokers {
		if broker.Controller {
			return broker.ID
		}
	}
	return -1
}

func parseBoolQuery(w http.ResponseWriter, r *http.Request, name string, fallback bool) (bool, bool) {
	value := strings.TrimSpace(r.URL.Query().Get(name))
	if value == "" {
		return fallback, true
	}
	parsed, err := strconv.ParseBool(value)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_query", name+" must be a boolean")
		return false, false
	}
	return parsed, true
}

func (s Server) handleBrokerFeatures(w http.ResponseWriter, r *http.Request) {
	if !allowReadMethod(w, r) {
		return
	}
	response := BrokerFeaturesResponse{ServerTime: time.Now().UTC()}
	if !s.requireKafka(w, &response.ErrorMessage) {
		writeJSON(w, http.StatusOK, response)
		return
	}
	cluster := s.activeCluster(r.Context()).Kafka
	features, err := s.kafka.GetClusterFeatureSnapshot(r.Context(), cluster)
	if err != nil {
		response.ErrorMessage = err.Error()
		writeJSON(w, http.StatusOK, response)
		return
	}
	versions, err := s.kafka.ListAPIVersions(r.Context(), cluster)
	if err != nil {
		response.ErrorMessage = err.Error()
		writeJSON(w, http.StatusOK, response)
		return
	}
	response.BrokerCount = features.BrokerCount
	for _, feature := range features.Features {
		response.Features = append(response.Features, ClusterFeatureRow{Name: string(feature.Name), Supported: feature.Supported, APIKey: feature.APIKey, APIName: feature.APIName, MinimumAPIVersion: feature.MinimumAPIVersion, SupportedBrokers: feature.SupportedBrokers, TotalBrokers: feature.TotalBrokers, Reason: feature.Reason, MinimumKafkaVersion: feature.MinimumKafkaVersion, ConfiguredKafkaVersion: feature.ConfiguredKafkaVersion})
	}
	for _, version := range versions {
		response.APIVersions = append(response.APIVersions, KafkaAPIVersionRow{BrokerID: version.BrokerID, APIKey: version.APIKey, APIName: version.APIName, MinVersion: version.MinVersion, MaxVersion: version.MaxVersion})
	}
	writeJSON(w, http.StatusOK, response)
}

func (s Server) handleClusterFeatureLevels(w http.ResponseWriter, r *http.Request) {
	if !allowReadMethod(w, r) {
		return
	}
	response := ClusterFeatureLevelsResponse{ServerTime: time.Now().UTC(), Epoch: -1, Features: []ClusterFeatureLevelRow{}}
	if !s.requireKafka(w, &response.ErrorMessage) {
		writeJSON(w, http.StatusOK, response)
		return
	}
	levels, err := s.kafka.ListClusterFeatureLevels(r.Context(), s.activeCluster(r.Context()).Kafka)
	if err != nil {
		response.ErrorMessage = err.Error()
		writeJSON(w, http.StatusOK, response)
		return
	}
	response.Epoch = levels.Epoch
	for _, feature := range levels.Features {
		response.Features = append(response.Features, ClusterFeatureLevelRow{Name: feature.Name, SupportedMin: feature.SupportedMin, SupportedMax: feature.SupportedMax, FinalizedMin: feature.FinalizedMin, FinalizedMax: feature.FinalizedMax, Finalized: feature.Finalized, BrokerCount: feature.BrokerCount})
	}
	response.Total = len(response.Features)
	writeJSON(w, http.StatusOK, response)
}

func (s Server) handleBrokerStorage(w http.ResponseWriter, r *http.Request) {
	if !allowReadMethod(w, r) {
		return
	}
	response := BrokerStorageResponse{ServerTime: time.Now().UTC(), Replicas: []BrokerStorageReplicaRow{}}
	if !s.requireKafka(w, &response.ErrorMessage) {
		writeJSON(w, http.StatusOK, response)
		return
	}
	request, query, ok := parseBrokerStorageRequest(w, r)
	if !ok {
		return
	}
	ctx, cancel := query.context(r.Context())
	defer cancel()
	page, err := s.kafka.ListBrokerLogDirectories(ctx, s.activeCluster(ctx).Kafka, request)
	if err != nil {
		response.ErrorMessage = err.Error()
		writeJSON(w, http.StatusOK, response)
		return
	}
	response.Total = page.Total
	for _, replica := range page.Replicas {
		response.Replicas = append(response.Replicas, BrokerStorageReplicaRow{BrokerID: replica.BrokerID, Path: replica.Path, Topic: replica.Topic, Partition: replica.Partition, SizeBytes: replica.SizeBytes, OffsetLag: replica.OffsetLag, Temporary: replica.Temporary, TotalBytes: replica.TotalBytes, UsableBytes: replica.UsableBytes})
	}
	if page.NextOffset > 0 {
		response.NextPageToken = encodeListCursor(page.NextOffset, query)
	}
	writeListJSON(w, http.StatusOK, response, "replicas", query)
}

func (s Server) handleBrokerConfigs(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPatch {
		s.handleAlterBrokerConfigs(w, r)
		return
	}
	if !allowReadMethod(w, r) {
		return
	}
	response := BrokerConfigsResponse{ServerTime: time.Now().UTC(), Configs: []BrokerConfigRow{}}
	if !s.requireKafka(w, &response.ErrorMessage) {
		writeJSON(w, http.StatusOK, response)
		return
	}
	request, query, ok := parseBrokerConfigsRequest(w, r)
	if !ok {
		return
	}
	ctx, cancel := query.context(r.Context())
	defer cancel()
	page, err := s.kafka.ListBrokerConfigPage(ctx, s.activeCluster(ctx).Kafka, request)
	if err != nil {
		response.ErrorMessage = err.Error()
		writeJSON(w, http.StatusOK, response)
		return
	}
	response.Total = page.Total
	for _, config := range page.Configs {
		row := BrokerConfigRow{BrokerID: config.BrokerID, Name: config.Name, Source: config.Source, ReadOnly: config.ReadOnly, Default: config.Default, Sensitive: config.Sensitive, Type: config.Type, Documentation: config.Documentation, Synonyms: []BrokerConfigSynonymRow{}}
		if !config.Sensitive {
			row.Value = config.Value
		}
		for _, synonym := range config.Synonyms {
			synonymRow := BrokerConfigSynonymRow{Name: synonym.Name, Source: synonym.Source}
			if !config.Sensitive {
				synonymRow.Value = synonym.Value
			}
			row.Synonyms = append(row.Synonyms, synonymRow)
		}
		response.Configs = append(response.Configs, row)
	}
	if page.NextOffset > 0 {
		response.NextPageToken = encodeListCursor(page.NextOffset, query)
	}
	writeListJSON(w, http.StatusOK, response, "configs", query)
}

func parseBrokerConfigsRequest(w http.ResponseWriter, r *http.Request) (kafka.ListBrokerConfigsRequest, listQuery, bool) {
	query := r.URL.Query()
	list, ok := parseListQuery(w, r, fieldSet("name"), fieldSet("broker_id", "name", "value", "source", "readonly", "default", "sensitive", "type", "documentation", "synonyms"), "name")
	if !ok {
		return kafka.ListBrokerConfigsRequest{}, listQuery{}, false
	}
	request := kafka.ListBrokerConfigsRequest{Filter: list.Filter, Offset: list.Offset, Limit: list.PageSize}
	for _, raw := range query["broker_id"] {
		id, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 32)
		if err != nil {
			writeAPIError(w, http.StatusBadRequest, "invalid_broker_configs_request", "broker_id must be a 32-bit integer")
			return kafka.ListBrokerConfigsRequest{}, listQuery{}, false
		}
		request.BrokerIDs = append(request.BrokerIDs, int32(id))
	}
	return request, list, true
}

func parseBrokerStorageRequest(w http.ResponseWriter, r *http.Request) (kafka.ListBrokerLogDirectoriesRequest, listQuery, bool) {
	query := r.URL.Query()
	list, ok := parseListQuery(w, r, fieldSet("broker"), fieldSet("broker_id", "path", "topic", "partition", "size_bytes", "offset_lag", "temporary", "total_bytes", "usable_bytes"), "broker")
	if !ok {
		return kafka.ListBrokerLogDirectoriesRequest{}, listQuery{}, false
	}
	request := kafka.ListBrokerLogDirectoriesRequest{Limit: list.PageSize, Offset: list.Offset}
	for _, raw := range query["broker_id"] {
		id, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 32)
		if err != nil {
			writeAPIError(w, http.StatusBadRequest, "invalid_broker_storage_request", "broker_id must be a 32-bit integer")
			return kafka.ListBrokerLogDirectoriesRequest{}, listQuery{}, false
		}
		request.BrokerIDs = append(request.BrokerIDs, int32(id))
	}
	return request, list, true
}

func encodeOffsetPageToken(offset int) string {
	return base64.RawURLEncoding.EncodeToString([]byte(strconv.Itoa(offset)))
}

func parseOffsetPageToken(w http.ResponseWriter, token string) (int, bool) {
	if strings.TrimSpace(token) == "" {
		return 0, true
	}
	decoded, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_page_token", "page_token is invalid")
		return 0, false
	}
	offset, err := strconv.Atoi(string(decoded))
	if err != nil || offset < 0 {
		writeAPIError(w, http.StatusBadRequest, "invalid_page_token", "page_token is invalid")
		return 0, false
	}
	return offset, true
}
