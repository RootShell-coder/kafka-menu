package kafka

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

func TestServiceListConsumerGroups(t *testing.T) {
	service := NewService(fakeFactory{
		admin: &fakeAdmin{
			groups: []ConsumerGroupSummary{{GroupID: "orders-ui", State: "Stable", Members: 1}},
		},
	})

	groups, err := service.ListConsumerGroups(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	})
	if err != nil {
		t.Fatalf("list consumer groups: %v", err)
	}
	if len(groups) != 1 || groups[0].GroupID != "orders-ui" {
		t.Fatalf("unexpected groups: %#v", groups)
	}
}

func TestServiceDescribeConsumerGroup(t *testing.T) {
	want := ConsumerGroupDetail{ConsumerGroupSummary: ConsumerGroupSummary{GroupID: "orders-ui", State: "Stable", Members: 1}, CoordinatorID: 2, CoordinatorAddress: "kafka-2:9092", Members: []ConsumerGroupMember{{MemberID: "member-a", GroupInstanceID: "instance-a", Assignments: []ConsumerGroupAssignment{{Topic: "orders", Partitions: []int32{0, 2}}}}}}
	service := NewService(fakeFactory{admin: &fakeAdmin{groupDetail: want}})
	got, err := service.DescribeConsumerGroup(context.Background(), ClusterConfig{Name: "Local", BootstrapServers: []string{"localhost:9092"}}, " orders-ui ")
	if err != nil {
		t.Fatalf("describe consumer group: %v", err)
	}
	if got.GroupID != want.GroupID || got.CoordinatorID != 2 || len(got.Members) != 1 || got.Members[0].GroupInstanceID != "instance-a" || len(got.Members[0].Assignments) != 1 {
		t.Fatalf("detail=%#v", got)
	}
}

func TestServiceListConsumerGroupOffsetsBatch(t *testing.T) {
	want := map[string][]GroupOffsetSummary{"group-a": {{GroupID: "group-a", Topic: "orders", Partition: 0}}}
	service := NewService(fakeFactory{admin: &fakeAdmin{batchOffsets: want}})
	got, err := service.ListConsumerGroupOffsetsBatch(context.Background(), ClusterConfig{Name: "Local", BootstrapServers: []string{"localhost:9092"}}, []string{" group-a "})
	if err != nil || len(got["group-a"]) != 1 {
		t.Fatalf("offsets=%#v error=%v", got, err)
	}
}

func TestServiceListConsumerGroupOffsetsBatchFallsBackWhenUnsupported(t *testing.T) {
	admin := &fakeAdmin{batchOffsetsErr: sarama.ErrUnsupportedVersion, offsets: []GroupOffsetSummary{{GroupID: "group-a", Topic: "orders", Partition: 0}}}
	service := NewService(fakeFactory{admin: admin})
	got, err := service.ListConsumerGroupOffsetsBatch(context.Background(), ClusterConfig{Name: "Local", BootstrapServers: []string{"localhost:9092"}}, []string{"group-a"})
	if err != nil || len(got["group-a"]) != 1 {
		t.Fatalf("offsets=%#v error=%v", got, err)
	}
}

func TestSummarizeConsumerGroupOffsetsKeepsUnavailableLagDistinctFromZero(t *testing.T) {
	summaries := SummarizeConsumerGroupOffsets([]string{"healthy", "partial", "missing"}, map[string][]GroupOffsetSummary{
		"healthy": {{GroupID: "healthy", Topic: "orders", Partition: 0, Lag: 4}, {GroupID: "healthy", Topic: "orders", Partition: 1, Lag: 6}},
		"partial": {{GroupID: "partial", Topic: "orders", Partition: 0, Lag: 3}, {GroupID: "partial", Topic: "orders", Partition: 1, Lag: -1, ErrorMessage: "partition unavailable"}},
	})
	if summary := summaries["healthy"]; !summary.Available || summary.OffsetCount != 2 || summary.TotalLag != 10 || summary.ErrorCount != 0 {
		t.Fatalf("healthy summary = %#v", summary)
	}
	if summary := summaries["partial"]; summary.Available || summary.OffsetCount != 2 || summary.ErrorCount != 1 {
		t.Fatalf("partial summary = %#v", summary)
	}
	if summary := summaries["missing"]; summary.Available || summary.OffsetCount != 0 || summary.TotalLag != 0 {
		t.Fatalf("missing summary = %#v", summary)
	}
}

func TestServiceListConsumerGroupOffsets(t *testing.T) {
	service := NewService(fakeFactory{
		admin: &fakeAdmin{
			offsets: []GroupOffsetSummary{{
				GroupID: "orders-ui", Topic: "orders", Partition: 0, Current: 10, LogEnd: 42, Lag: 32,
			}},
		},
	})

	offsets, err := service.ListConsumerGroupOffsets(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	}, "orders-ui")
	if err != nil {
		t.Fatalf("list offsets: %v", err)
	}
	if len(offsets) != 1 || offsets[0].Lag != 32 {
		t.Fatalf("unexpected offsets: %#v", offsets)
	}
}

func TestServiceCreateTopic(t *testing.T) {
	admin := &fakeAdmin{}
	service := NewService(fakeFactory{admin: admin})

	result, err := service.CreateTopic(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	}, CreateTopicRequest{
		Name:              "orders",
		Partitions:        3,
		ReplicationFactor: 1,
		ValidateOnly:      true,
		Configs: map[string]string{
			"cleanup.policy": "compact",
			"retention.ms":   "604800000",
		},
	})
	if err != nil {
		t.Fatalf("create topic: %v", err)
	}
	if result.Status != OperationStatusPreviewed {
		t.Fatalf("create topic status = %q", result.Status)
	}
	if admin.createTopicRequest.Name != "orders" || !admin.createTopicRequest.ValidateOnly {
		t.Fatalf("unexpected create topic request: %#v", admin.createTopicRequest)
	}
	if admin.createTopicRequest.Configs["cleanup.policy"] != "compact" || admin.createTopicRequest.Configs["retention.ms"] != "604800000" {
		t.Fatalf("unexpected create topic configs: %#v", admin.createTopicRequest.Configs)
	}
}

func TestServiceCreateTopicRejectsInvalidRequest(t *testing.T) {
	service := NewService(fakeFactory{})

	result, err := service.CreateTopic(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	}, CreateTopicRequest{Name: "orders"})
	if err == nil {
		t.Fatal("expected invalid create topic request error")
	}
	assertOperationError(t, result, err, ErrorCodeInvalidRequest, OperationStatusFailed)
}

func TestServiceCreateTopicTimeoutHasUnknownOutcome(t *testing.T) {
	block := make(chan struct{})
	defer close(block)
	service := NewService(fakeFactory{admin: &fakeAdmin{createTopicBlock: block}})

	result, err := service.CreateTopic(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          10 * time.Millisecond,
	}, CreateTopicRequest{Name: "orders", Partitions: 1, ReplicationFactor: 1})
	assertOperationError(t, result, err, ErrorCodeTimeout, OperationStatusOutcomeUnknown)
	details, _ := ErrorDetails(err)
	if !details.Retriable || !details.OutcomeUnknown {
		t.Fatalf("timeout flags = retriable:%v outcome_unknown:%v", details.Retriable, details.OutcomeUnknown)
	}
}

func TestServiceCreateTopicRejectsUnsupportedClusterBeforeMutation(t *testing.T) {
	admin := &fakeAdmin{apiVersions: []APIVersion{{BrokerID: 1, APIKey: 3, APIName: "Metadata", MaxVersion: 12}}}
	service := NewService(fakeFactory{admin: admin})

	result, err := service.CreateTopic(context.Background(), ClusterConfig{
		ID:               "legacy",
		Name:             "Legacy",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	}, CreateTopicRequest{Name: "orders", Partitions: 1, ReplicationFactor: 1})
	assertOperationError(t, result, err, ErrorCodeUnsupportedByCluster, OperationStatusFailed)
	if admin.createTopicRequest.Name != "" {
		t.Fatalf("unsupported cluster received create request: %#v", admin.createTopicRequest)
	}
}

func TestServiceClusterFeatureSnapshotUsesCacheAndInvalidation(t *testing.T) {
	admin := &fakeAdmin{}
	service := NewService(fakeFactory{admin: admin})
	cfg := ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: time.Second}

	if _, err := service.GetClusterFeatureSnapshot(context.Background(), cfg); err != nil {
		t.Fatalf("first feature snapshot: %v", err)
	}
	if _, err := service.GetClusterFeatureSnapshot(context.Background(), cfg); err != nil {
		t.Fatalf("cached feature snapshot: %v", err)
	}
	if admin.listAPIVersionsCalls != 1 {
		t.Fatalf("API version calls = %d, want 1", admin.listAPIVersionsCalls)
	}
	service.InvalidateClusterFeatures("local")
	if _, err := service.GetClusterFeatureSnapshot(context.Background(), cfg); err != nil {
		t.Fatalf("feature snapshot after invalidation: %v", err)
	}
	if admin.listAPIVersionsCalls != 2 {
		t.Fatalf("API version calls after invalidation = %d, want 2", admin.listAPIVersionsCalls)
	}
}

func TestServiceClusterFeatureSnapshotRejectsAdvertisedButUnavailableSCRAM(t *testing.T) {
	admin := &fakeAdmin{scramCredentialsErr: sarama.ErrUnsupportedVersion}
	service := NewService(fakeFactory{admin: admin})
	cfg := ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: time.Second}

	snapshot, err := service.GetClusterFeatureSnapshot(context.Background(), cfg)
	if err != nil {
		t.Fatalf("feature snapshot: %v", err)
	}
	feature, ok := snapshot.Feature(FeatureSCRAMAlter)
	if !ok || feature.Supported || !strings.Contains(feature.Reason, "rejects runtime requests") {
		t.Fatalf("SCRAM feature = %#v, want runtime unsupported", feature)
	}
	if admin.listSCRAMCredentialsCalls != 1 {
		t.Fatalf("SCRAM probe calls = %d, want 1", admin.listSCRAMCredentialsCalls)
	}
	if _, err := service.GetClusterFeatureSnapshot(context.Background(), cfg); err != nil {
		t.Fatalf("cached feature snapshot: %v", err)
	}
	if admin.listSCRAMCredentialsCalls != 1 {
		t.Fatalf("cached SCRAM probe calls = %d, want 1", admin.listSCRAMCredentialsCalls)
	}
}

func TestServiceClusterFeatureSnapshotDoesNotTreatSCRAMAuthorizationAsUnsupported(t *testing.T) {
	admin := &fakeAdmin{scramCredentialsErr: sarama.ErrClusterAuthorizationFailed}
	service := NewService(fakeFactory{admin: admin})
	cfg := ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: time.Second}

	snapshot, err := service.GetClusterFeatureSnapshot(context.Background(), cfg)
	if err != nil {
		t.Fatalf("feature snapshot: %v", err)
	}
	feature, ok := snapshot.Feature(FeatureSCRAMAlter)
	if !ok || !feature.Supported {
		t.Fatalf("SCRAM feature = %#v, want API supported despite authorization failure", feature)
	}
}

func TestServiceCreatePartitions(t *testing.T) {
	admin := &fakeAdmin{}
	service := NewService(fakeFactory{admin: admin})

	result, err := service.CreatePartitions(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	}, CreatePartitionsRequest{
		Name:            "orders",
		TotalPartitions: 6,
		ValidateOnly:    true,
	})
	if err != nil {
		t.Fatalf("create partitions: %v", err)
	}
	if result.Status != OperationStatusPreviewed {
		t.Fatalf("create partitions status = %q", result.Status)
	}
	if admin.createPartitionsRequest.Name != "orders" || admin.createPartitionsRequest.TotalPartitions != 6 || !admin.createPartitionsRequest.ValidateOnly {
		t.Fatalf("unexpected create partitions request: %#v", admin.createPartitionsRequest)
	}
}

func TestServiceCreatePartitionsRejectsInvalidRequest(t *testing.T) {
	service := NewService(fakeFactory{})

	result, err := service.CreatePartitions(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	}, CreatePartitionsRequest{Name: "orders"})
	if err == nil {
		t.Fatal("expected invalid create partitions request error")
	}
	assertOperationError(t, result, err, ErrorCodeInvalidRequest, OperationStatusFailed)
}

func TestServiceDeleteTopic(t *testing.T) {
	admin := &fakeAdmin{}
	service := NewService(fakeFactory{admin: admin})

	result, err := service.DeleteTopic(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	}, DeleteTopicRequest{Name: "orders"})
	if err != nil {
		t.Fatalf("delete topic: %v", err)
	}
	if result.Status != OperationStatusSucceeded {
		t.Fatalf("delete topic status = %q", result.Status)
	}
	if admin.deleteTopicRequest.Name != "orders" {
		t.Fatalf("unexpected delete topic request: %#v", admin.deleteTopicRequest)
	}
}

func TestServiceDeleteTopicRejectsInvalidRequest(t *testing.T) {
	service := NewService(fakeFactory{})

	result, err := service.DeleteTopic(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	}, DeleteTopicRequest{})
	if err == nil {
		t.Fatal("expected invalid delete topic request error")
	}
	assertOperationError(t, result, err, ErrorCodeInvalidRequest, OperationStatusFailed)
}

func TestServiceAlterTopicConfigs(t *testing.T) {
	admin := &fakeAdmin{}
	service := NewService(fakeFactory{admin: admin})

	result, err := service.AlterTopicConfigs(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	}, AlterTopicConfigsRequest{
		Name:         "orders",
		Configs:      map[string]string{"retention.ms": "60000"},
		DeleteKeys:   []string{"compression.type"},
		ValidateOnly: true,
	})
	if err != nil {
		t.Fatalf("alter topic configs: %v", err)
	}
	if result.Status != OperationStatusPreviewed {
		t.Fatalf("alter topic configs status = %q", result.Status)
	}
	if admin.alterTopicConfigsRequest.Name != "orders" || !admin.alterTopicConfigsRequest.ValidateOnly {
		t.Fatalf("unexpected alter topic configs request: %#v", admin.alterTopicConfigsRequest)
	}
	if admin.alterTopicConfigsRequest.Configs["retention.ms"] != "60000" || len(admin.alterTopicConfigsRequest.DeleteKeys) != 1 {
		t.Fatalf("unexpected alter topic configs payload: %#v", admin.alterTopicConfigsRequest)
	}
}

func TestServiceAlterTopicConfigsRejectsInvalidRequest(t *testing.T) {
	service := NewService(fakeFactory{})

	result, err := service.AlterTopicConfigs(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	}, AlterTopicConfigsRequest{Name: "orders"})
	if err == nil {
		t.Fatal("expected invalid alter topic configs request error")
	}
	assertOperationError(t, result, err, ErrorCodeInvalidRequest, OperationStatusFailed)
}

func TestServiceDeleteRecordsPreviewAndApply(t *testing.T) {
	admin := &fakeAdmin{offsetLookupResults: map[string]map[int32]OffsetLookupResult{"orders": {0: {Offset: 42}}}}
	service := NewService(fakeFactory{admin: admin})
	cfg := ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: time.Second}
	request := DeleteRecordsRequest{Topic: "orders", Partitions: []DeleteRecordsPartitionRequest{{Partition: 0, BeforeOffset: 42}}, PreviewOnly: true}

	result, err := service.DeleteRecords(context.Background(), cfg, request)
	if err != nil || result.Operation.Status != OperationStatusPreviewed || result.Partitions[0].BeforeOffset != 42 {
		t.Fatalf("delete records preview result=%#v error=%v", result, err)
	}
	if admin.deleteRecordsCalled {
		t.Fatal("preview called DeleteRecords")
	}

	request.PreviewOnly = false
	result, err = service.DeleteRecords(context.Background(), cfg, request)
	if err != nil || result.Operation.Status != OperationStatusSubmitted || !admin.deleteRecordsCalled {
		t.Fatalf("delete records apply result=%#v called=%v error=%v", result, admin.deleteRecordsCalled, err)
	}
}

func TestServiceDeleteRecordsRejectsDuplicatePartition(t *testing.T) {
	service := NewService(fakeFactory{admin: &fakeAdmin{}})
	result, err := service.DeleteRecords(context.Background(), ClusterConfig{Name: "Local", BootstrapServers: []string{"localhost:9092"}}, DeleteRecordsRequest{
		Topic: "orders", Partitions: []DeleteRecordsPartitionRequest{{Partition: 0, BeforeOffset: 1}, {Partition: 0, BeforeOffset: 2}}, PreviewOnly: true,
	})
	assertOperationError(t, result.Operation, err, ErrorCodeInvalidRequest, OperationStatusFailed)
}

func assertOperationError(t *testing.T, result OperationResult, err error, code ErrorCode, status OperationStatus) {
	t.Helper()
	details, ok := ErrorDetails(err)
	if !ok {
		t.Fatalf("error is not an OperationError: %T %v", err, err)
	}
	if details.Code != code {
		t.Fatalf("error code = %q, want %q", details.Code, code)
	}
	if result.Status != status {
		t.Fatalf("operation status = %q, want %q", result.Status, status)
	}
}

func TestServiceProduceMessage(t *testing.T) {
	producer := &fakeProducer{
		result: ProduceMessageResult{Partition: 1, Offset: 42},
	}
	service := NewService(fakeFactory{admin: &fakeAdmin{}, producer: producer})
	timestamp := time.Date(2026, 7, 8, 4, 30, 0, 0, time.UTC)

	result, err := service.ProduceMessage(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	}, ProduceMessageRequest{
		Topic:     "orders",
		Key:       []byte("id-1"),
		Value:     []byte(`{"status":"new"}`),
		Headers:   map[string][]byte{"source": []byte("ui")},
		Partition: 1,
		Timestamp: timestamp,
	})
	if err != nil {
		t.Fatalf("produce message: %v", err)
	}
	if result.Partition != 1 || result.Offset != 42 {
		t.Fatalf("unexpected result: %#v", result)
	}
	if result.Operation.Status != OperationStatusSucceeded || result.Operation.Targets[0].Target.Partition != 1 {
		t.Fatalf("unexpected produce operation: %#v", result.Operation)
	}
	if producer.request.Topic != "orders" || string(producer.request.Value) != `{"status":"new"}` || producer.request.Partition != 1 {
		t.Fatalf("unexpected produce request: %#v", producer.request)
	}
	if !producer.closed {
		t.Fatal("expected producer to be closed")
	}
}

func TestServiceProduceMessageRejectsInvalidRequest(t *testing.T) {
	service := NewService(fakeFactory{})

	result, err := service.ProduceMessage(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	}, ProduceMessageRequest{Partition: -2})
	if err == nil {
		t.Fatal("expected invalid produce message request error")
	}
	assertOperationError(t, result.Operation, err, ErrorCodeInvalidRequest, OperationStatusFailed)
}

func TestServiceProduceMessageEnforcesServerRecordLimit(t *testing.T) {
	service := NewService(fakeFactory{})
	result, err := service.ProduceMessage(context.Background(), ClusterConfig{
		Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: time.Second,
		ProduceMaxRecordBytes: 1024, ProduceMaxRequestBytes: 2048,
	}, ProduceMessageRequest{Topic: "orders", Partition: -1, Value: make([]byte, 1025)})
	if err == nil || !strings.Contains(err.Error(), "server limit of 1024 bytes") {
		t.Fatalf("result=%#v error=%v", result, err)
	}
	assertOperationError(t, result.Operation, err, ErrorCodeInvalidRequest, OperationStatusFailed)
}

func TestServiceProduceMessageRequiresManualPartitionWhenConfigured(t *testing.T) {
	service := NewService(fakeFactory{})
	result, err := service.ProduceMessage(context.Background(), ClusterConfig{
		Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: time.Second,
		ProducePartitioner: ProducePartitionerManual,
	}, ProduceMessageRequest{Topic: "orders", Partition: -1})
	if err == nil || !strings.Contains(err.Error(), "requires an explicit partition") {
		t.Fatalf("result=%#v error=%v", result, err)
	}
}

func TestServiceProduceMessageBatchEnforcesServerRequestLimit(t *testing.T) {
	service := NewService(fakeFactory{})
	result, err := service.ProduceMessageBatch(context.Background(), ClusterConfig{
		Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: time.Second,
		ProduceMaxRecordBytes: 1024, ProduceMaxRequestBytes: 1500,
	}, ProduceMessageBatchRequest{Messages: []ProduceMessageRequest{
		{Topic: "orders", Partition: -1, Value: make([]byte, 800)},
		{Topic: "orders", Partition: -1, Value: make([]byte, 800)},
	}})
	if err == nil || !strings.Contains(err.Error(), "server request limit of 1500 bytes") {
		t.Fatalf("result=%#v error=%v", result, err)
	}
	assertOperationError(t, result.Operation, err, ErrorCodeInvalidRequest, OperationStatusFailed)
}

func TestServiceProduceMessageBatchReturnsPartialResults(t *testing.T) {
	producer := &fakeProducer{results: []ProduceMessageResult{{Partition: 0, Offset: 10}, {}}, errors: []error{nil, sarama.ErrTopicAuthorizationFailed}}
	service := NewService(fakeFactory{admin: &fakeAdmin{}, producer: producer})
	result, err := service.ProduceMessageBatch(context.Background(), ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: time.Second}, ProduceMessageBatchRequest{Messages: []ProduceMessageRequest{
		{Topic: "orders", Partition: 0, Value: []byte("one")},
		{Topic: "orders", Partition: 1, Value: []byte("two")},
	}})
	if err == nil {
		t.Fatal("expected partial batch error")
	}
	if result.Operation.Status != OperationStatusPartial || len(result.Operation.Targets) != 2 {
		t.Fatalf("unexpected operation: %#v", result.Operation)
	}
	if result.Operation.Targets[1].Error == nil || result.Operation.Targets[1].Error.Code != ErrorCodeAuthorization {
		t.Fatalf("unexpected second target: %#v", result.Operation.Targets[1])
	}
	if len(producer.requests) != 2 || !producer.closed {
		t.Fatalf("producer state: %#v", producer)
	}
}

func TestServiceProduceMessageBatchRejectsMixedPartitionModes(t *testing.T) {
	service := NewService(fakeFactory{})
	result, err := service.ProduceMessageBatch(context.Background(), ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: time.Second}, ProduceMessageBatchRequest{Messages: []ProduceMessageRequest{
		{Topic: "orders", Partition: -1}, {Topic: "orders", Partition: 0},
	}})
	if err == nil || result.Operation.Status != OperationStatusFailed {
		t.Fatalf("result=%#v error=%v", result, err)
	}
}

func TestServiceReadMessages(t *testing.T) {
	reader := &fakeReader{
		messages: []MessageRecord{{
			Topic:     "orders",
			Partition: 0,
			Offset:    7,
			Value:     []byte(`{"status":"new"}`),
		}},
	}
	service := NewService(fakeFactory{reader: reader})

	messages, err := service.ReadMessages(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	}, ReadMessagesRequest{
		Topic:     "orders",
		Partition: 0,
		Start:     MessageReadFromOffset,
		Offset:    7,
		Limit:     10,
		MaxBytes:  1024,
	})
	if err != nil {
		t.Fatalf("read messages: %v", err)
	}
	if len(messages) != 1 || messages[0].Offset != 7 {
		t.Fatalf("unexpected messages: %#v", messages)
	}
	if reader.request.Topic != "orders" || reader.request.Offset != 7 {
		t.Fatalf("unexpected read request: %#v", reader.request)
	}
	if !reader.closed {
		t.Fatal("expected reader to be closed")
	}
}

func TestServiceReadMessagesAppliesDefaultsAndCaps(t *testing.T) {
	reader := &fakeReader{}
	service := NewService(fakeFactory{reader: reader})

	_, err := service.ReadMessages(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	}, ReadMessagesRequest{
		Topic:     "orders",
		Partition: 0,
		Start:     MessageReadFromLatest,
		Limit:     2000,
		MaxBytes:  32 * 1024 * 1024,
	})
	if err != nil {
		t.Fatalf("read messages: %v", err)
	}
	if reader.request.Limit != 500 {
		t.Fatalf("expected limit cap, got %d", reader.request.Limit)
	}
	if reader.request.MaxBytes != 10*1024*1024 {
		t.Fatalf("expected max bytes cap, got %d", reader.request.MaxBytes)
	}
}

func TestMessageReadDurationHasIndependentHardLimit(t *testing.T) {
	if got := messageReadDuration(2 * time.Minute); got != maxMessageReadDuration {
		t.Fatalf("message read duration = %s, want %s", got, maxMessageReadDuration)
	}
	if got := messageReadDuration(3 * time.Second); got != 3*time.Second {
		t.Fatalf("short cluster timeout changed to %s", got)
	}
	if got := messageReadDuration(0); got != maxMessageReadDuration {
		t.Fatalf("default message read duration = %s, want %s", got, maxMessageReadDuration)
	}
}

func TestServiceReadMessagesRejectsInvalidRequest(t *testing.T) {
	service := NewService(fakeFactory{})

	_, err := service.ReadMessages(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	}, ReadMessagesRequest{
		Topic:     "orders",
		Partition: -1,
	})
	if err == nil {
		t.Fatal("expected invalid read messages request error")
	}
}

func TestNormalizeReadMessagesRequestAcceptsOldest(t *testing.T) {
	request, err := normalizeReadMessagesRequest(ReadMessagesRequest{
		Topic: "orders", Partition: 0, Start: MessageReadFromOldest, Limit: 25, MaxBytes: 2048,
	})
	if err != nil {
		t.Fatalf("normalize oldest read: %v", err)
	}
	if request.Start != MessageReadFromOldest || request.Limit != 25 || request.MaxBytes != 2048 {
		t.Fatalf("unexpected normalized oldest read: %#v", request)
	}
}

func TestCalculateMessageReadWindow(t *testing.T) {
	tests := []struct {
		name        string
		start       int64
		oldest      int64
		newest      int64
		limit       int
		wantStart   int64
		wantTargets int
	}{
		{
			name:        "short topic does not wait for full limit",
			start:       0,
			oldest:      0,
			newest:      1,
			limit:       50,
			wantStart:   0,
			wantTargets: 1,
		},
		{
			name:        "start below oldest is clamped",
			start:       0,
			oldest:      5,
			newest:      9,
			limit:       50,
			wantStart:   5,
			wantTargets: 4,
		},
		{
			name:        "start at log end returns empty",
			start:       9,
			oldest:      5,
			newest:      9,
			limit:       50,
			wantStart:   9,
			wantTargets: 0,
		},
		{
			name:        "limit caps available messages",
			start:       5,
			oldest:      5,
			newest:      100,
			limit:       10,
			wantStart:   5,
			wantTargets: 10,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			window := calculateMessageReadWindow(tt.start, tt.oldest, tt.newest, tt.limit)
			if window.startOffset != tt.wantStart || window.targetCount != tt.wantTargets {
				t.Fatalf("window = %#v, want start=%d target=%d", window, tt.wantStart, tt.wantTargets)
			}
		})
	}
}
