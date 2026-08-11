package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type fakeBrokerTopologyStore struct {
	mu      sync.Mutex
	entries []storage.BrokerTopologyEntry
	err     error
}

func (f *fakeBrokerTopologyStore) ReplaceBrokerTopology(_ context.Context, _ string, entries []storage.BrokerTopologyEntry) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.entries = append([]storage.BrokerTopologyEntry(nil), entries...)
	return nil
}

func (f *fakeBrokerTopologyStore) GetBrokerTopology(context.Context, string) ([]storage.BrokerTopologyEntry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]storage.BrokerTopologyEntry(nil), f.entries...), f.err
}

func (f *fakeBrokerTopologyStore) UpdateBrokerProbe(_ context.Context, _ string, broker storage.BrokerTopologyEntry) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for index := range f.entries {
		if f.entries[index].BrokerID == broker.BrokerID {
			f.entries[index].StatusKnown = broker.StatusKnown
			f.entries[index].Connected = broker.Connected
			f.entries[index].LatencyAvailable = broker.LatencyAvailable
			f.entries[index].LatencyMilliseconds = broker.LatencyMilliseconds
			f.entries[index].ConnectionError = broker.ConnectionError
			f.entries[index].CheckedAt = broker.CheckedAt
			return nil
		}
	}
	return nil
}

func TestBrokersEndpointReturnsBrokerRows(t *testing.T) {
	mux := http.NewServeMux()
	kafkaReader := &fakeKafkaMetadataReader{}
	New(Options{
		Kafka: kafkaReader,
		BrokerTopology: &fakeBrokerTopologyStore{entries: []storage.BrokerTopologyEntry{{
			BrokerID: 1, Address: "kafka-1:9092", Host: "kafka-1", Port: "9092", Controller: true, StatusKnown: true, Connected: true,
			MetricsAvailable: true, ReplicaCount: 12, ReplicaSizeBytes: 4096, TotalBytes: 8192, UsableBytes: 2048,
			LeadershipAvailable: true, LeaderCount: 7, PreferredLeaderCount: 6,
		}}},
	}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/brokers", nil))

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusOK)
	}
	var body BrokersResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.ControllerID != 1 || body.Total != 1 || !body.Brokers[0].Controller || !body.Brokers[0].Connected || !body.Brokers[0].MetricsAvailable || body.Brokers[0].ReplicaCount != 12 || body.Brokers[0].TotalBytes != 8192 || !body.Brokers[0].LeadershipAvailable || body.Brokers[0].LeaderCount != 7 || body.Brokers[0].PreferredLeaderCount != 6 {
		t.Fatalf("unexpected brokers response: %#v", body)
	}
	if kafkaReader.listBrokersCalls != 0 || kafkaReader.probeBrokersCalls != 0 {
		t.Fatalf("brokers endpoint called Kafka: list=%d probe=%d", kafkaReader.listBrokersCalls, kafkaReader.probeBrokersCalls)
	}
}

func TestBrokersEndpointDoesNotLoadReplicaMetrics(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{
		Kafka:          &fakeKafkaMetadataReader{brokerReplicaMetricsErr: errors.New("describe log dirs denied")},
		BrokerTopology: &fakeBrokerTopologyStore{entries: []storage.BrokerTopologyEntry{{BrokerID: 1, Address: "kafka-1:9092"}}},
	}).Register(mux)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/brokers", nil))
	var body BrokersResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if response.Code != http.StatusOK || body.Total != 1 || body.Brokers[0].MetricsAvailable || body.MetricsError != "" {
		t.Fatalf("unexpected database brokers response: %#v", body)
	}
}

func TestBrokersEndpointReportsDatabaseFailureWithoutKafkaFallback(t *testing.T) {
	mux := http.NewServeMux()
	kafkaReader := &fakeKafkaMetadataReader{brokers: []kafka.Broker{{ID: 1, Addr: "kafka-1:9092"}}}
	New(Options{Kafka: kafkaReader, BrokerTopology: &fakeBrokerTopologyStore{err: errors.New("postgres unavailable")}}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/brokers", nil))
	var body BrokersResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if response.Code != http.StatusOK || body.Total != 0 || body.ErrorMessage != "broker topology storage is unavailable" {
		t.Fatalf("unexpected storage failure response: %#v", body)
	}
	if kafkaReader.listBrokersCalls != 0 || kafkaReader.probeBrokersCalls != 0 {
		t.Fatalf("database failure fell back to Kafka: list=%d probe=%d", kafkaReader.listBrokersCalls, kafkaReader.probeBrokersCalls)
	}
}

func TestBrokersEndpointKeepsPartialTopologyWhenClusterMetadataFails(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{
		Kafka: &fakeKafkaMetadataReader{brokersErr: errors.New("controller is unavailable")},
		BrokerTopology: &fakeBrokerTopologyStore{entries: []storage.BrokerTopologyEntry{
			{BrokerID: 1, Address: "kafka-1:9092", StatusKnown: true, ConnectionError: "connection refused"},
			{BrokerID: 2, Address: "kafka-2:9092", StatusKnown: true, Connected: true},
		}},
	}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/brokers", nil))
	var body BrokersResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if response.Code != http.StatusOK || body.Total != 2 || body.ControllerID != -1 || body.Brokers[0].Connected || !body.Brokers[1].Connected || body.ErrorMessage != "" {
		t.Fatalf("unexpected partial brokers response: %#v", body)
	}
}

func TestBrokersEndpointUsesPersistedTopologyWhenKafkaReturnsNoMetadata(t *testing.T) {
	mux := http.NewServeMux()
	topology := &fakeBrokerTopologyStore{entries: []storage.BrokerTopologyEntry{
		{BrokerID: 1, Address: "kafka-1:9092", Host: "kafka-1", Port: "9092", Controller: true, StatusKnown: true},
		{BrokerID: 2, Address: "kafka-2:9092", Host: "kafka-2", Port: "9092", StatusKnown: true, Connected: true, LatencyAvailable: true, LatencyMilliseconds: 3},
	}}
	New(Options{
		Kafka:          &fakeKafkaMetadataReader{brokersErr: errors.New("metadata timeout")},
		Cluster:        kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"kafka-1:9092"}},
		BrokerTopology: topology,
	}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/brokers", nil))
	var body BrokersResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if response.Code != http.StatusOK || body.Total != 2 || body.ControllerID != 1 || body.ErrorMessage != "" || body.Brokers[0].Connected || !body.Brokers[1].Connected || body.Brokers[1].LatencyMilliseconds != 3 {
		t.Fatalf("unexpected persisted topology response: %#v", body)
	}
}

func TestConsumerGroupsEndpointFiltersSortsAndPages(t *testing.T) {
	mux := http.NewServeMux()
	reader := &fakeKafkaMetadataReader{groups: []kafka.ConsumerGroupSummary{
		{GroupID: "orders-a", State: "Stable", Protocol: "range", Members: 2},
		{GroupID: "payments", State: "Empty", Protocol: "range"},
		{GroupID: "orders-b", State: "Stable", Protocol: "cooperative", Members: 3},
	}, batchOffsets: map[string][]kafka.GroupOffsetSummary{
		"orders-a": {{GroupID: "orders-a", Topic: "orders", Partition: 0, Lag: 2}},
		"orders-b": {{GroupID: "orders-b", Topic: "orders", Partition: 0, Lag: 7}},
	}}
	New(Options{Kafka: reader}).Register(mux)

	first := httptest.NewRecorder()
	mux.ServeHTTP(first, httptest.NewRequest(http.MethodGet, "/api/v1/consumer-groups?filter=orders&sort=members&order=desc&page_size=1", nil))
	if first.Code != http.StatusOK {
		t.Fatalf("first status=%d body=%s", first.Code, first.Body.String())
	}
	var page ConsumerGroupsResponse
	if err := json.Unmarshal(first.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if page.Total != 2 || len(page.Groups) != 1 || page.Groups[0].GroupID != "orders-b" || !page.Groups[0].LagAvailable || page.Groups[0].TotalLag != 7 || page.NextPageToken == "" {
		t.Fatalf("first page = %#v", page)
	}
	if len(reader.lastBatchGroups) != 1 || reader.lastBatchGroups[0] != "orders-b" {
		t.Fatalf("batch groups = %#v", reader.lastBatchGroups)
	}

	second := httptest.NewRecorder()
	mux.ServeHTTP(second, httptest.NewRequest(http.MethodGet, "/api/v1/consumer-groups?filter=orders&sort=members&order=desc&page_size=1&page_token="+page.NextPageToken, nil))
	if second.Code != http.StatusOK {
		t.Fatalf("second status=%d body=%s", second.Code, second.Body.String())
	}
	page = ConsumerGroupsResponse{}
	if err := json.Unmarshal(second.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Groups) != 1 || page.Groups[0].GroupID != "orders-a" || page.NextPageToken != "" {
		t.Fatalf("second page = %#v", page)
	}
}

func TestConsumerGroupsEndpointKeepsRowsWhenBatchLagFails(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{Kafka: &fakeKafkaMetadataReader{
		groups:          []kafka.ConsumerGroupSummary{{GroupID: "orders", State: "Stable"}},
		batchOffsetsErr: errors.New("offset fetch denied"),
	}}).Register(mux)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/consumer-groups", nil))
	var body ConsumerGroupsResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if response.Code != http.StatusOK || len(body.Groups) != 1 || body.Groups[0].LagAvailable || body.ErrorMessage != "" || body.LagError == "" || strings.Contains(body.LagError, "denied") {
		t.Fatalf("response = %#v", body)
	}
}

func TestBrokerFeaturesEndpointReturnsAggregateAndRawVersions(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{Kafka: &fakeKafkaMetadataReader{
		featureSnapshot: kafka.ClusterFeatureSnapshot{BrokerCount: 1, Features: []kafka.ClusterFeature{{Name: kafka.FeatureBrokerAlterConfig, Supported: true, APIKey: 44, APIName: "IncrementalAlterConfigs", MinimumAPIVersion: 0, SupportedBrokers: 1, TotalBrokers: 1}}},
		apiVersions:     []kafka.APIVersion{{BrokerID: 1, APIKey: 44, APIName: "IncrementalAlterConfigs", MinVersion: 0, MaxVersion: 1}},
	}}).Register(mux)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/brokers/features", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d", response.Code)
	}
	var body BrokerFeaturesResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.BrokerCount != 1 || len(body.Features) != 1 || !body.Features[0].Supported || len(body.APIVersions) != 1 {
		t.Fatalf("unexpected response: %#v", body)
	}
}

func TestBrokerStorageEndpointUsesBrokerFilterAndCursor(t *testing.T) {
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{brokerStoragePage: kafka.BrokerLogDirectoryPage{
		Replicas: []kafka.BrokerLogDirectoryReplica{{BrokerID: 2, Path: "/data", Topic: "orders", Partition: 1, SizeBytes: 42}},
		Total:    3, NextOffset: 2,
	}}
	New(Options{Kafka: fakeKafka}).Register(mux)
	response := httptest.NewRecorder()
	token := encodeListCursor(1, listQuery{Sort: "broker"})
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/brokers/storage?broker_id=2&page_size=1&page_token="+token, nil))
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d", response.Code)
	}
	var body BrokerStorageResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.Total != 3 || len(body.Replicas) != 1 || body.NextPageToken == "" {
		t.Fatalf("unexpected response: %#v", body)
	}
	if fakeKafka.lastBrokerStorageRequest.Offset != 1 || fakeKafka.lastBrokerStorageRequest.Limit != 1 || len(fakeKafka.lastBrokerStorageRequest.BrokerIDs) != 1 || fakeKafka.lastBrokerStorageRequest.BrokerIDs[0] != 2 {
		t.Fatalf("unexpected request: %#v", fakeKafka.lastBrokerStorageRequest)
	}
}

func TestBrokerStorageEndpointRejectsInvalidCursor(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{Kafka: &fakeKafkaMetadataReader{}}).Register(mux)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/brokers/storage?page_token=not-valid!", nil))
	if response.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", response.Code)
	}
}

func TestBrokerConfigsEndpointRedactsSensitiveValuesAndUsesCursor(t *testing.T) {
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{brokerConfigPage: kafka.BrokerConfigPage{Configs: []kafka.BrokerConfig{{BrokerID: 1, Name: "ssl.keystore.password", Value: "must-not-render", Sensitive: true, Synonyms: []kafka.BrokerConfigSynonym{{Name: "ssl.keystore.password", Value: "also-secret", Source: "STATIC_BROKER_CONFIG"}}}}, Total: 2, NextOffset: 1}}
	New(Options{Kafka: fakeKafka}).Register(mux)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/brokers/configs?broker_id=1&filter=ssl&page_size=1", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d", response.Code)
	}
	var body BrokerConfigsResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(body.Configs) != 1 || body.Configs[0].Value != "" || body.Configs[0].Synonyms[0].Value != "" || body.NextPageToken == "" {
		t.Fatalf("unexpected response: %#v", body)
	}
	if fakeKafka.lastBrokerConfigRequest.Filter != "ssl" || fakeKafka.lastBrokerConfigRequest.BrokerIDs[0] != 1 {
		t.Fatalf("unexpected request: %#v", fakeKafka.lastBrokerConfigRequest)
	}
	if strings.Contains(response.Body.String(), "must-not-render") || strings.Contains(response.Body.String(), "also-secret") {
		t.Fatal("sensitive value leaked into JSON")
	}
}

func TestAlterBrokerConfigsEndpointAuditsWithoutValues(t *testing.T) {
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{alterBrokerConfigResult: kafka.NewOperationResult("broker.alter_config", []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "broker_config", Name: "broker:1"}, Status: kafka.OperationStatusPreviewed}})}
	auditStore := &fakeAuditStore{}
	New(Options{Kafka: fakeKafka, Audit: auditStore, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}}).Register(mux)
	request := httptest.NewRequest(http.MethodPatch, "/api/v1/brokers/configs", strings.NewReader(`{"broker_ids":[1],"set":{"num.io.threads":"secret-value"},"delete":[],"validate_only":true}`))
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d body=%s", response.Code, response.Body.String())
	}
	if !fakeKafka.lastAlterBrokerConfigRequest.ValidateOnly || fakeKafka.lastAlterBrokerConfigRequest.Set["num.io.threads"] != "secret-value" {
		t.Fatalf("unexpected core request: %#v", fakeKafka.lastAlterBrokerConfigRequest)
	}
	if len(auditStore.recorded) != 2 {
		t.Fatalf("audit count = %d", len(auditStore.recorded))
	}
	for _, event := range auditStore.recorded {
		if strings.Contains(event.RequestJSON, "secret-value") || strings.Contains(event.ErrorMessage, "secret-value") {
			t.Fatalf("config value leaked to audit: %#v", event)
		}
	}
}

func TestAlterBrokerConfigsEndpointRejectsReadonlyClusterBeforeKafka(t *testing.T) {
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{}
	auditStore := &fakeAuditStore{}
	New(Options{Kafka: fakeKafka, Audit: auditStore, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}, ReadOnly: true}}).Register(mux)
	request := httptest.NewRequest(http.MethodPatch, "/api/v1/brokers/configs", strings.NewReader(`{"broker_ids":[1],"set":{"num.io.threads":"4"}}`))
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusForbidden {
		t.Fatalf("status = %d body=%s", response.Code, response.Body.String())
	}
	if len(fakeKafka.lastAlterBrokerConfigRequest.BrokerIDs) != 0 {
		t.Fatal("Kafka mutation was called for readonly cluster")
	}
}

func TestTopicDetailEndpointReturnsPartitionsAndConfigs(t *testing.T) {
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{topicDetails: []kafka.TopicDetail{{
		Name:     "orders",
		Internal: false,
		Partitions: []kafka.PartitionDetail{{
			ID:       0,
			Leader:   1,
			Replicas: []int32{1, 2, 3},
			ISR:      []int32{1, 2, 3},
			Oldest:   10,
			Newest:   20,
		}},
		Configs:       map[string]string{"cleanup.policy": "delete"},
		ConfigEntries: []kafka.TopicConfig{{Name: "retention.ms", Value: "604800000", Source: "dynamic"}},
	}}}
	New(Options{Kafka: fakeKafka}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/topics/orders", nil))

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusOK)
	}
	var body TopicDetailResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Topic.Name != "orders" || body.Topic.Partitions[0].Newest != 20 || body.Topic.ConfigEntries[0].Name != "retention.ms" {
		t.Fatalf("unexpected topic detail: %#v", body)
	}
	if fakeKafka.lastTopicNames[0] != "orders" {
		t.Fatalf("topic name = %q, want orders", fakeKafka.lastTopicNames[0])
	}
}

func TestTopicDetailEndpointMapsDeletedTopicToNotFound(t *testing.T) {
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{topicDetailsErr: &kafka.OperationError{
		Code: kafka.ErrorCodeNotFound,
		Err:  errors.New("topic or partition does not exist"),
	}}
	New(Options{Kafka: fakeKafka}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/topics/deleted", nil))
	if response.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d: %s", response.Code, http.StatusNotFound, response.Body.String())
	}
	var body ErrorResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Error.Code != string(kafka.ErrorCodeNotFound) {
		t.Fatalf("error code = %q, want %q", body.Error.Code, kafka.ErrorCodeNotFound)
	}
}

func TestConsumerGroupEndpointsReturnGroupsAndOffsets(t *testing.T) {
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{
		groups:      []kafka.ConsumerGroupSummary{{GroupID: "workers", State: "Stable", ProtocolType: "consumer", Protocol: "range", Members: 2}},
		groupDetail: kafka.ConsumerGroupDetail{ConsumerGroupSummary: kafka.ConsumerGroupSummary{GroupID: "workers", State: "Stable", Members: 1}, CoordinatorID: 2, CoordinatorAddress: "kafka-2:9092", Members: []kafka.ConsumerGroupMember{{MemberID: "member-a", GroupInstanceID: "instance-a", Assignments: []kafka.ConsumerGroupAssignment{{Topic: "orders", Partitions: []int32{0, 1}}}}}},
		offsets: []kafka.GroupOffsetSummary{{
			GroupID:   "workers",
			Topic:     "orders",
			Partition: 0,
			Current:   12,
			LogEnd:    20,
			Lag:       8,
		}, {GroupID: "workers", Topic: "orders", Partition: 1, Current: 5, LogEnd: 6, Lag: 1}},
	}
	New(Options{Kafka: fakeKafka}).Register(mux)

	groupsResponse := httptest.NewRecorder()
	mux.ServeHTTP(groupsResponse, httptest.NewRequest(http.MethodGet, "/api/v1/consumer-groups", nil))
	if groupsResponse.Code != http.StatusOK {
		t.Fatalf("groups status = %d, want %d", groupsResponse.Code, http.StatusOK)
	}
	var groups ConsumerGroupsResponse
	if err := json.Unmarshal(groupsResponse.Body.Bytes(), &groups); err != nil {
		t.Fatalf("decode groups: %v", err)
	}
	if groups.Total != 1 || groups.Groups[0].GroupID != "workers" {
		t.Fatalf("unexpected groups: %#v", groups)
	}
	detailResponse := httptest.NewRecorder()
	mux.ServeHTTP(detailResponse, httptest.NewRequest(http.MethodGet, "/api/v1/consumer-groups/workers", nil))
	if detailResponse.Code != http.StatusOK {
		t.Fatalf("detail status = %d, want %d", detailResponse.Code, http.StatusOK)
	}
	var detail ConsumerGroupDetailResponse
	if err := json.Unmarshal(detailResponse.Body.Bytes(), &detail); err != nil {
		t.Fatalf("decode detail: %v", err)
	}
	if detail.Group.CoordinatorID != 2 || len(detail.Group.MemberDetails) != 1 || detail.Group.MemberDetails[0].GroupInstanceID != "instance-a" || len(detail.Group.MemberDetails[0].Assignments) != 1 {
		t.Fatalf("unexpected detail: %#v", detail)
	}

	offsetsResponse := httptest.NewRecorder()
	mux.ServeHTTP(offsetsResponse, httptest.NewRequest(http.MethodGet, "/api/v1/consumer-groups/workers/offsets?page_size=1", nil))
	if offsetsResponse.Code != http.StatusOK {
		t.Fatalf("offsets status = %d, want %d", offsetsResponse.Code, http.StatusOK)
	}
	var offsets GroupOffsetsResponse
	if err := json.Unmarshal(offsetsResponse.Body.Bytes(), &offsets); err != nil {
		t.Fatalf("decode offsets: %v", err)
	}
	if offsets.Total != 2 || len(offsets.Offsets) != 1 || offsets.Offsets[0].Lag != 8 || offsets.NextPageToken == "" || fakeKafka.lastGroupID != "workers" {
		t.Fatalf("unexpected offsets: %#v group=%q", offsets, fakeKafka.lastGroupID)
	}
}

func TestMessagesEndpointReturnsBase64ValuesAndPassesLimits(t *testing.T) {
	mux := http.NewServeMux()
	timestamp := time.Date(2026, 7, 9, 12, 0, 0, 0, time.UTC)
	fakeKafka := &fakeKafkaMetadataReader{messages: []kafka.MessageRecord{{
		Topic:     "orders",
		Partition: 1,
		Offset:    42,
		Timestamp: timestamp,
		Key:       []byte("key"),
		Value:     []byte("value"),
		Headers:   []kafka.MessageHeader{{Key: "trace", Value: []byte("abc")}},
	}}}
	New(Options{Kafka: fakeKafka}).Register(mux)

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/api/v1/messages?topic=orders&partition=1&start=offset&offset=42&limit=10&max_bytes=1024", nil)
	mux.ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusOK)
	}
	var body MessagesResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Total != 1 || body.Messages[0].KeyBase64 != "a2V5" || body.Messages[0].ValueBase64 != "dmFsdWU=" {
		t.Fatalf("unexpected messages: %#v", body)
	}
	if fakeKafka.lastReadRequest.Topic != "orders" || fakeKafka.lastReadRequest.Partition != 1 || fakeKafka.lastReadRequest.Limit != 10 {
		t.Fatalf("unexpected read request: %#v", fakeKafka.lastReadRequest)
	}
}

func TestMessagesEndpointRejectsMissingTopic(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{Kafka: &fakeKafkaMetadataReader{}}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/messages", nil))

	if response.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusBadRequest)
	}
}

func TestMessagesEndpointDecodesJSONWithoutDroppingBase64(t *testing.T) {
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{messages: []kafka.MessageRecord{{Topic: "orders", Partition: 0, Value: []byte(" {\n \"id\": 1 } "), Key: []byte("not-json"), Headers: []kafka.MessageHeader{{Key: "meta", Value: []byte(`{"ok":true}`)}}}}}
	New(Options{Kafka: fakeKafka}).Register(mux)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/messages?topic=orders&decode=json", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("status=%d: %s", response.Code, response.Body.String())
	}
	var body MessagesResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	message := body.Messages[0]
	if message.ValueText != `{"id":1}` || message.ValueBase64 == "" || message.KeyDecodeError != "value is not valid JSON" || message.Headers[0].ValueText != `{"ok":true}` {
		t.Fatalf("unexpected decoded message: %#v", message)
	}
}

func TestMessagesEndpointRejectsUnknownDecodeMode(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{Kafka: &fakeKafkaMetadataReader{}}).Register(mux)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/messages?topic=orders&decode=avro", nil))
	if response.Code != http.StatusBadRequest {
		t.Fatalf("status=%d, want %d", response.Code, http.StatusBadRequest)
	}
}

func TestMessagesEndpointDistinguishesNullEmptyAndOriginalSize(t *testing.T) {
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{messages: []kafka.MessageRecord{
		{Topic: "orders", Partition: 0, Offset: 1, ValuePresent: false},
		{Topic: "orders", Partition: 0, Offset: 2, Value: []byte{}, ValuePresent: true},
		{Topic: "orders", Partition: 0, Offset: 3, Value: []byte("part"), ValuePresent: true, ValueSize: 100, Truncated: true},
	}}
	New(Options{Kafka: fakeKafka}).Register(mux)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/messages?topic=orders", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("status=%d: %s", response.Code, response.Body.String())
	}
	var body MessagesResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Messages[0].ValuePresent || !body.Messages[1].ValuePresent {
		t.Fatalf("null and empty values were not preserved: %#v", body.Messages)
	}
	if body.Messages[2].ValueSize != 100 || !body.Messages[2].Truncated {
		t.Fatalf("original truncated size was not preserved: %#v", body.Messages[2])
	}
}

func TestACLsEndpointReturnsReadOnlyBindings(t *testing.T) {
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{acls: []kafka.ACLBinding{{
		ResourceType:   "Topic",
		ResourceName:   "orders",
		PatternType:    "Literal",
		Principal:      "User:app",
		Host:           "*",
		Operation:      "Read",
		PermissionType: "Allow",
	}, {ResourceType: "Topic", ResourceName: "payments", Principal: "User:other"}}}
	New(Options{Kafka: fakeKafka}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/acls?filter=orders&page_size=1", nil))

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusOK)
	}
	var body ACLsResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Total != 1 || body.ACLs[0].ResourceName != "orders" || body.ACLs[0].Principal != "User:app" {
		t.Fatalf("unexpected ACL response: %#v", body)
	}
	if fakeKafka.listACLsCalls != 1 {
		t.Fatalf("ListACLs calls = %d, want 1", fakeKafka.listACLsCalls)
	}
}

func TestQuotasEndpointReturnsReadOnlyClientQuotas(t *testing.T) {
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{quotas: []kafka.ClientQuota{{
		Entity:    "user=app",
		ConfigKey: "producer_byte_rate",
		Value:     1048576,
	}, {Entity: "user=other", ConfigKey: "producer_byte_rate", Value: 2}}}
	New(Options{Kafka: fakeKafka}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/quotas?filter=app&page_size=1", nil))

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusOK)
	}
	var body QuotasResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Total != 1 || body.Quotas[0].Entity != "user=app" || body.Quotas[0].Value != 1048576 {
		t.Fatalf("unexpected quotas response: %#v", body)
	}
	if fakeKafka.listQuotasCalls != 1 {
		t.Fatalf("ListClientQuotas calls = %d, want 1", fakeKafka.listQuotasCalls)
	}
}

func TestSCRAMEndpointReturnsReadOnlyCredentialMetadata(t *testing.T) {
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{scramCredentials: []kafka.SCRAMCredential{{
		User:       "app",
		Mechanism:  "SCRAM-SHA-512",
		Iterations: 4096,
	}, {User: "other", Mechanism: "SCRAM-SHA-256", Iterations: 8192}}}
	New(Options{Kafka: fakeKafka}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/scram?filter=app&page_size=1", nil))

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusOK)
	}
	var body SCRAMResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Total != 1 || body.Credentials[0].User != "app" || body.Credentials[0].Iterations != 4096 {
		t.Fatalf("unexpected SCRAM response: %#v", body)
	}
	if fakeKafka.listSCRAMCalls != 1 {
		t.Fatalf("ListSCRAMCredentials calls = %d, want 1", fakeKafka.listSCRAMCalls)
	}
}

func TestReassignmentsEndpointReturnsReadOnlyActiveReassignments(t *testing.T) {
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{reassignments: []kafka.PartitionReassignment{
		{
			Topic:             "orders",
			Partition:         2,
			Replicas:          []int32{1, 2, 3},
			AddingReplicas:    []int32{4},
			RemovingReplicas:  []int32{1},
			ProgressAvailable: true,
			ProgressPercent:   42,
			CopiedBytes:       420,
			EstimatedBytes:    1000,
			ProgressUpdatedAt: time.Date(2026, 7, 12, 12, 0, 0, 0, time.UTC),
		},
		{Topic: "payments", Partition: 1, AddingReplicas: []int32{3}, RemovingReplicas: []int32{2}},
	}}
	New(Options{Kafka: fakeKafka}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/reassignments", nil))

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusOK)
	}
	var body ReassignmentsResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Total != 2 || body.Reassignments[0].Topic != "orders" || body.Reassignments[0].AddingReplicas[0] != 4 || !body.Reassignments[0].ProgressAvailable || body.Reassignments[0].ProgressPercent != 42 || body.Reassignments[0].CopiedBytes != 420 {
		t.Fatalf("unexpected reassignments response: %#v", body)
	}
	if body.Reassignments[1].ProgressAvailable || body.Reassignments[1].ProgressPercent != 0 || body.Reassignments[1].CopiedBytes != 0 || body.Reassignments[1].EstimatedBytes != 0 || !body.Reassignments[1].ProgressUpdatedAt.IsZero() {
		t.Fatalf("unavailable progress response: %#v", body.Reassignments[1])
	}
	if fakeKafka.listReassignCalls != 1 {
		t.Fatalf("ListPartitionReassignments calls = %d, want 1", fakeKafka.listReassignCalls)
	}
}

func TestACLRowsAreCanonicalForSignedPreviewComparison(t *testing.T) {
	bindings := []kafka.ACLBinding{
		{ResourceType: "Topic", ResourceName: "z", PatternType: "Literal", Principal: "User:b", Host: "*", Operation: "Read", PermissionType: "Allow"},
		{ResourceType: "Topic", ResourceName: "a", PatternType: "Literal", Principal: "User:a", Host: "*", Operation: "Read", PermissionType: "Allow"},
	}
	forward := aclRows(bindings)
	reverse := aclRows([]kafka.ACLBinding{bindings[1], bindings[0]})
	if !reflect.DeepEqual(forward, reverse) {
		t.Fatalf("canonical ACL rows differ: %#v != %#v", forward, reverse)
	}
}
