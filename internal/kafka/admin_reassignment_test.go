package kafka

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

func TestServiceListPartitionReassignments(t *testing.T) {
	service := NewService(fakeFactory{
		admin: &fakeAdmin{
			partitionReassignments: []PartitionReassignment{{
				Topic:            "orders",
				Partition:        0,
				Replicas:         []int32{1, 2},
				AddingReplicas:   []int32{2},
				RemovingReplicas: []int32{3},
			}},
		},
	})

	reassignments, err := service.ListPartitionReassignments(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	})
	if err != nil {
		t.Fatalf("list partition reassignments: %v", err)
	}
	if len(reassignments) != 1 || reassignments[0].Topic != "orders" || reassignments[0].Partition != 0 {
		t.Fatalf("unexpected partition reassignments: %#v", reassignments)
	}
}

func TestServiceListBrokerReplicaMetricsIncludesSelectedBrokerWithNoReplicas(t *testing.T) {
	service := NewService(fakeFactory{admin: &fakeAdmin{}})
	metrics, err := service.ListBrokerReplicaMetrics(context.Background(), ClusterConfig{
		ID:               "local",
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		KafkaVersion:     "4.0.0",
		Timeout:          time.Second,
	}, []int32{2})
	if err != nil {
		t.Fatalf("list broker replica metrics: %v", err)
	}
	if len(metrics) != 1 || metrics[0].BrokerID != 2 || metrics[0].ReplicaCount != 0 {
		t.Fatalf("metrics = %#v, want broker 2 with zero replicas", metrics)
	}
}

func TestServiceListPartitionReassignmentsCachesSnapshotAndCaptureTime(t *testing.T) {
	admin := &fakeAdmin{
		partitionReassignments: []PartitionReassignment{{Topic: "orders", Partition: 0, AddingReplicas: []int32{2}, RemovingReplicas: []int32{1}}},
		brokerLogDirectories: []BrokerLogDirectoryReplica{
			{BrokerID: 1, Topic: "orders", Partition: 0, SizeBytes: 100},
			{BrokerID: 2, Topic: "orders", Partition: 0, SizeBytes: 50},
		},
	}
	service := NewService(fakeFactory{admin: admin})
	cfg := ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: time.Second}
	first, err := service.ListPartitionReassignments(context.Background(), cfg)
	if err != nil {
		t.Fatalf("first list: %v", err)
	}
	time.Sleep(time.Millisecond)
	second, err := service.ListPartitionReassignments(context.Background(), cfg)
	if err != nil {
		t.Fatalf("second list: %v", err)
	}
	if admin.describeBrokerLogDirectoryCalls != 1 {
		t.Fatalf("DescribeBrokerLogDirectories calls = %d, want 1", admin.describeBrokerLogDirectoryCalls)
	}
	if len(first) != 1 || !first[0].ProgressAvailable || first[0].ProgressPercent != 50 {
		t.Fatalf("first progress = %#v", first)
	}
	if len(second) != 1 || !second[0].ProgressUpdatedAt.Equal(first[0].ProgressUpdatedAt) {
		t.Fatalf("cached progress timestamps: first=%#v second=%#v", first, second)
	}
}

func TestServiceListPartitionReassignmentsSkipsOrDegradesProgressFanout(t *testing.T) {
	t.Run("completed or cancelled movement", func(t *testing.T) {
		admin := &fakeAdmin{}
		service := NewService(fakeFactory{admin: admin})
		rows, err := service.ListPartitionReassignments(context.Background(), ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: time.Second})
		if err != nil || len(rows) != 0 {
			t.Fatalf("rows=%#v err=%v", rows, err)
		}
		if admin.describeBrokerLogDirectoryCalls != 0 {
			t.Fatalf("DescribeBrokerLogDirectories calls = %d, want 0", admin.describeBrokerLogDirectoryCalls)
		}
	})

	t.Run("log directory API unavailable", func(t *testing.T) {
		admin := &fakeAdmin{
			partitionReassignments:        []PartitionReassignment{{Topic: "orders", Partition: 0, AddingReplicas: []int32{2}, RemovingReplicas: []int32{1}}},
			describeBrokerLogDirectoryErr: errors.New("log directory data unavailable"),
		}
		service := NewService(fakeFactory{admin: admin})
		rows, err := service.ListPartitionReassignments(context.Background(), ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: time.Second})
		if err != nil || len(rows) != 1 {
			t.Fatalf("rows=%#v err=%v", rows, err)
		}
		if rows[0].ProgressAvailable || !rows[0].ProgressUpdatedAt.IsZero() {
			t.Fatalf("degraded progress = %#v", rows[0])
		}
	})
}

func TestServiceAlterPartitionReassignments(t *testing.T) {
	admin := &fakeAdmin{
		brokers: []Broker{{ID: 1}, {ID: 2}, {ID: 3}},
		topicDetails: []TopicDetail{{
			Name: "orders",
			Partitions: []PartitionDetail{
				{ID: 0, Replicas: []int32{1, 2}},
				{ID: 1, Replicas: []int32{2, 1}},
			},
		}},
	}
	service := NewService(fakeFactory{admin: admin})

	result, err := service.AlterPartitionReassignments(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	}, AlterPartitionReassignmentsRequest{
		Plan: PartitionReassignmentPlan{
			Topic: "orders",
			Changes: []PartitionReassignmentPlanChange{{
				Partition:        1,
				CurrentReplicas:  []int32{2, 1},
				TargetReplicas:   []int32{2, 3},
				AddingReplicas:   []int32{3},
				RemovingReplicas: []int32{1},
			}},
		},
	})
	if err != nil {
		t.Fatalf("alter partition reassignments: %v", err)
	}
	if result.Status != OperationStatusSubmitted || len(result.Targets) != 1 || result.Targets[0].Target.Partition != 1 {
		t.Fatalf("unexpected alter reassignment operation: %#v", result)
	}
	if !admin.alterPartitionReassignmentsCalled {
		t.Fatal("expected alter partition reassignments call")
	}
	if admin.alterPartitionReassignmentsRequest.Plan.Topic != "orders" {
		t.Fatalf("unexpected reassignment request: %#v", admin.alterPartitionReassignmentsRequest)
	}
}

func TestServicePlanPartitionReassignmentReturnsTypedInvalidRequestForNoop(t *testing.T) {
	admin := &fakeAdmin{
		brokers: []Broker{{ID: 1}, {ID: 2}, {ID: 3}},
		topicDetails: []TopicDetail{{
			Name:       "orders",
			Partitions: []PartitionDetail{{ID: 0, Replicas: []int32{1, 2, 3}}},
		}},
	}
	service := NewService(fakeFactory{admin: admin})
	defer service.Close()
	_, err := service.PlanPartitionReassignment(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	}, PartitionReassignmentRequest{
		Topic:   "orders",
		Changes: []PartitionReassignmentChange{{Partition: 0, TargetReplicas: []int32{1, 2, 3}}},
	})
	details, ok := ErrorDetails(err)
	if !ok || details.Code != ErrorCodeInvalidRequest || !strings.Contains(err.Error(), "target replicas match current replicas") {
		t.Fatalf("error = %#v, details = %#v", err, details)
	}
}

func TestServiceCancelPartitionReassignments(t *testing.T) {
	admin := &fakeAdmin{
		topicDetails: []TopicDetail{{
			Name: "orders",
			Partitions: []PartitionDetail{
				{ID: 0, Replicas: []int32{1, 2}},
				{ID: 1, Replicas: []int32{2, 1}},
			},
		}},
	}
	service := NewService(fakeFactory{admin: admin})

	result, err := service.CancelPartitionReassignments(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	}, CancelPartitionReassignmentsRequest{
		Topic:      "orders",
		Partitions: []int32{1},
	})
	if err != nil {
		t.Fatalf("cancel partition reassignments: %v", err)
	}
	if result.Status != OperationStatusSubmitted || len(result.Targets) != 1 || result.Targets[0].Target.Partition != 1 {
		t.Fatalf("unexpected cancel reassignment operation: %#v", result)
	}
	if !admin.cancelPartitionReassignmentsCalled {
		t.Fatal("expected cancel partition reassignments call")
	}
	if admin.cancelPartitionReassignmentsRequest.Topic != "orders" || len(admin.cancelPartitionReassignmentsRequest.Partitions) != 1 || admin.cancelPartitionReassignmentsRequest.Partitions[0] != 1 {
		t.Fatalf("unexpected cancel reassignment request: %#v", admin.cancelPartitionReassignmentsRequest)
	}
}

func TestServiceListBrokerConfigs(t *testing.T) {
	service := NewService(fakeFactory{
		admin: &fakeAdmin{
			brokerConfigs: []BrokerConfig{{
				BrokerID:  1,
				Name:      "num.network.threads",
				Value:     "3",
				Source:    "StaticBroker",
				ReadOnly:  false,
				Default:   false,
				Sensitive: false,
			}},
		},
	})

	configs, err := service.ListBrokerConfigs(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	})
	if err != nil {
		t.Fatalf("list broker configs: %v", err)
	}
	if len(configs) != 1 || configs[0].BrokerID != 1 || configs[0].Name != "num.network.threads" {
		t.Fatalf("unexpected broker configs: %#v", configs)
	}
}

func TestServiceListBrokerConfigPageFiltersAndPaginates(t *testing.T) {
	service := NewService(fakeFactory{admin: &fakeAdmin{brokerConfigs: []BrokerConfig{
		{BrokerID: 1, Name: "num.io.threads", Value: "8", Source: "default"},
		{BrokerID: 1, Name: "num.network.threads", Value: "3", Source: "dynamic"},
		{BrokerID: 2, Name: "num.network.threads", Value: "4", Source: "dynamic"},
	}}})
	page, err := service.ListBrokerConfigPage(context.Background(), ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: time.Second}, ListBrokerConfigsRequest{BrokerIDs: []int32{1}, Filter: "threads", Limit: 1})
	if err != nil {
		t.Fatalf("list broker config page: %v", err)
	}
	if page.Total != 2 || len(page.Configs) != 1 || page.Configs[0].Name != "num.io.threads" || page.NextOffset != 1 {
		t.Fatalf("unexpected page: %#v", page)
	}
}

func TestServiceListBrokerLogDirectoriesBoundsAndSortsResults(t *testing.T) {
	admin := &fakeAdmin{
		brokers: []Broker{{ID: 2}, {ID: 1}},
		brokerLogDirectories: []BrokerLogDirectoryReplica{
			{BrokerID: 2, Path: "/data", Topic: "z", Partition: 1, SizeBytes: 20},
			{BrokerID: 1, Path: "/data", Topic: "a", Partition: 0, SizeBytes: 10},
		},
	}
	service := NewService(fakeFactory{admin: admin})
	page, err := service.ListBrokerLogDirectories(context.Background(), ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: time.Second}, ListBrokerLogDirectoriesRequest{Limit: 1})
	if err != nil {
		t.Fatalf("list broker log directories: %v", err)
	}
	if len(page.Replicas) != 1 || page.Replicas[0].BrokerID != 1 || page.Total != 2 || page.NextOffset != 1 {
		t.Fatalf("unexpected page: %#v", page)
	}
	if len(admin.describeBrokerLogDirectoryIDs) != 2 {
		t.Fatalf("unexpected selected brokers: %#v", admin.describeBrokerLogDirectoryIDs)
	}
}

func TestServiceAlterBrokerConfigsReportsPartialResult(t *testing.T) {
	admin := &fakeAdmin{
		brokerConfigs: []BrokerConfig{
			{BrokerID: 1, Name: "num.network.threads"},
			{BrokerID: 2, Name: "num.network.threads"},
		},
		alterBrokerConfigErrors: map[int32]error{2: sarama.ErrClusterAuthorizationFailed},
	}
	service := NewService(fakeFactory{admin: admin})
	result, err := service.AlterBrokerConfigs(context.Background(), ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: time.Second}, AlterBrokerConfigsRequest{BrokerIDs: []int32{2, 1}, Set: map[string]string{"num.network.threads": "4"}})
	if err == nil {
		t.Fatal("expected partial-result error")
	}
	if result.Status != OperationStatusPartial || len(result.Targets) != 2 {
		t.Fatalf("unexpected result: %#v", result)
	}
	if result.Targets[0].Status != OperationStatusSucceeded || result.Targets[1].Error == nil || result.Targets[1].Error.Code != ErrorCodeAuthorization {
		t.Fatalf("unexpected targets: %#v", result.Targets)
	}
	if len(admin.alterBrokerConfigRequests) != 2 {
		t.Fatalf("expected both broker calls, got %d", len(admin.alterBrokerConfigRequests))
	}
}

func TestServiceAlterBrokerConfigsRejectsSensitiveAndReadOnlyEntries(t *testing.T) {
	for name, config := range map[string]BrokerConfig{
		"sensitive": {BrokerID: 1, Name: "password", Sensitive: true},
		"read-only": {BrokerID: 1, Name: "broker.id", ReadOnly: true},
	} {
		t.Run(name, func(t *testing.T) {
			admin := &fakeAdmin{brokerConfigs: []BrokerConfig{config}}
			service := NewService(fakeFactory{admin: admin})
			_, err := service.AlterBrokerConfigs(context.Background(), ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: time.Second}, AlterBrokerConfigsRequest{BrokerIDs: []int32{1}, Set: map[string]string{config.Name: "value"}})
			if err == nil {
				t.Fatal("expected immutable config error")
			}
			if len(admin.alterBrokerConfigRequests) != 0 {
				t.Fatal("mutation must not be called")
			}
		})
	}
}

func TestServiceElectPreferredLeaders(t *testing.T) {
	admin := &fakeAdmin{}
	service := NewService(fakeFactory{admin: admin})
	result, err := service.ElectPreferredLeaders(context.Background(), ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: time.Second}, ElectPreferredLeadersRequest{Topic: "orders", Partitions: []int32{0, 1}})
	if err != nil || result.Status != OperationStatusSubmitted || len(result.Targets) != 2 {
		t.Fatalf("elect leaders result=%#v error=%v", result, err)
	}
	if admin.electPreferredLeadersRequest.Topic != "orders" {
		t.Fatalf("election request = %#v", admin.electPreferredLeadersRequest)
	}
}

func TestServiceElectUncleanLeadersOnlyForLeaderlessPartitions(t *testing.T) {
	admin := &fakeAdmin{topicDetails: []TopicDetail{{Name: "orders", Partitions: []PartitionDetail{{ID: 0, Leader: -1, Replicas: []int32{1, 2}}}}}}
	service := NewService(fakeFactory{admin: admin})
	request := ElectUncleanLeadersRequest{Topic: "orders", Partitions: []int32{0}}
	result, err := service.ElectUncleanLeaders(context.Background(), ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: time.Second}, request)
	if err != nil || result.Status != OperationStatusSubmitted {
		t.Fatalf("unclean election result = %#v, err=%v", result, err)
	}
	if admin.electUncleanLeadersRequest.Topic != "orders" || len(admin.electUncleanLeadersRequest.Partitions) != 1 {
		t.Fatalf("unclean request = %#v", admin.electUncleanLeadersRequest)
	}
}

func TestServiceElectUncleanLeadersRejectsPartitionWithLeader(t *testing.T) {
	admin := &fakeAdmin{topicDetails: []TopicDetail{{Name: "orders", Partitions: []PartitionDetail{{ID: 0, Leader: 1, Replicas: []int32{1, 2}}}}}}
	service := NewService(fakeFactory{admin: admin})
	result, err := service.ElectUncleanLeaders(context.Background(), ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: time.Second}, ElectUncleanLeadersRequest{Topic: "orders", Partitions: []int32{0}})
	if err == nil || result.Status != OperationStatusFailed || len(admin.electUncleanLeadersRequest.Partitions) != 0 {
		t.Fatalf("unclean election result = %#v, request=%#v, err=%v", result, admin.electUncleanLeadersRequest, err)
	}
}

func TestServicePlansAndUpdatesClusterFeatures(t *testing.T) {
	admin := &fakeAdmin{
		featureLevels:        ClusterFeatureLevels{Epoch: 7, Features: []ClusterFeatureLevel{{Name: "metadata.version", SupportedMin: 1, SupportedMax: 5, Finalized: true, FinalizedMin: 1, FinalizedMax: 3, BrokerCount: 3}}},
		featureUpdateResults: []ClusterFeatureUpdateResult{{Name: "metadata.version"}},
	}
	service := NewService(fakeFactory{admin: admin})
	cfg := ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: time.Second}
	plan, err := service.PlanClusterFeatureUpdates(context.Background(), cfg, []ClusterFeatureUpdate{{Name: "metadata.version", MaxVersionLevel: 4}})
	if err != nil || plan.Epoch != 7 || len(plan.Updates) != 1 || plan.Updates[0].CurrentFinalized != 3 {
		t.Fatalf("plan=%#v err=%v", plan, err)
	}
	result, err := service.UpdateClusterFeatures(context.Background(), cfg, UpdateClusterFeaturesRequest{Plan: plan})
	if err != nil || result.Status != OperationStatusSubmitted || len(admin.featureUpdates) != 1 || admin.featureUpdates[0].MaxVersionLevel != 4 {
		t.Fatalf("result=%#v updates=%#v err=%v", result, admin.featureUpdates, err)
	}
}

func TestServiceAcceptsSuccessfulClusterFeatureUpdateWithoutPerFeatureResults(t *testing.T) {
	admin := &fakeAdmin{featureLevels: ClusterFeatureLevels{Epoch: 7, Features: []ClusterFeatureLevel{{Name: "transaction.version", SupportedMin: 0, SupportedMax: 2, Finalized: true, FinalizedMax: 1, BrokerCount: 3}}}}
	service := NewService(fakeFactory{admin: admin})
	cfg := ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: time.Second}
	plan, err := service.PlanClusterFeatureUpdates(context.Background(), cfg, []ClusterFeatureUpdate{{Name: "transaction.version", MaxVersionLevel: 2}})
	if err != nil {
		t.Fatal(err)
	}
	result, err := service.UpdateClusterFeatures(context.Background(), cfg, UpdateClusterFeaturesRequest{Plan: plan})
	if err != nil || result.Status != OperationStatusSubmitted || len(result.Targets) != 1 || result.Targets[0].Status != OperationStatusSubmitted {
		t.Fatalf("result=%#v err=%v", result, err)
	}
}

func TestServiceRejectsUnsafeOrStaleClusterFeatureUpdate(t *testing.T) {
	admin := &fakeAdmin{featureLevels: ClusterFeatureLevels{Epoch: 8, Features: []ClusterFeatureLevel{{Name: "metadata.version", SupportedMin: 1, SupportedMax: 5, Finalized: true, FinalizedMax: 3, BrokerCount: 3}}}}
	service := NewService(fakeFactory{admin: admin})
	cfg := ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: time.Second}
	if _, err := service.PlanClusterFeatureUpdates(context.Background(), cfg, []ClusterFeatureUpdate{{Name: "metadata.version", MaxVersionLevel: 2}}); err == nil {
		t.Fatal("downgrade without allow_downgrade accepted")
	}
	stale := ClusterFeatureUpdatePlan{Epoch: 7, Updates: []ClusterFeaturePlannedUpdate{{Name: "metadata.version", SupportedMin: 1, SupportedMax: 5, CurrentFinalized: 3, TargetLevel: 4}}}
	result, err := service.UpdateClusterFeatures(context.Background(), cfg, UpdateClusterFeaturesRequest{Plan: stale})
	if err == nil || len(admin.featureUpdates) != 0 || result.Status == OperationStatusSucceeded {
		t.Fatalf("result=%#v updates=%#v err=%v", result, admin.featureUpdates, err)
	}
}

func TestServicePreservesPerFeatureUpdateFailure(t *testing.T) {
	admin := &fakeAdmin{
		featureLevels:        ClusterFeatureLevels{Epoch: 1, Features: []ClusterFeatureLevel{{Name: "feature.a", SupportedMin: 1, SupportedMax: 3}, {Name: "feature.b", SupportedMin: 1, SupportedMax: 3}}},
		featureUpdateResults: []ClusterFeatureUpdateResult{{Name: "feature.a"}, {Name: "feature.b", Code: ErrorCodeAuthorization, ErrorMessage: "denied"}},
	}
	service := NewService(fakeFactory{admin: admin})
	cfg := ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: time.Second}
	plan, err := service.PlanClusterFeatureUpdates(context.Background(), cfg, []ClusterFeatureUpdate{{Name: "feature.a", MaxVersionLevel: 2}, {Name: "feature.b", MaxVersionLevel: 2}})
	if err != nil {
		t.Fatal(err)
	}
	result, err := service.UpdateClusterFeatures(context.Background(), cfg, UpdateClusterFeaturesRequest{Plan: plan})
	if err != nil || result.Status != OperationStatusPartial || result.Targets[1].Error == nil || result.Targets[1].Error.Code != ErrorCodeAuthorization {
		t.Fatalf("result=%#v err=%v", result, err)
	}
}

func TestServicePreservesFeatureResultsReturnedWithTopLevelError(t *testing.T) {
	admin := &fakeAdmin{
		featureLevels:        ClusterFeatureLevels{Epoch: 1, Features: []ClusterFeatureLevel{{Name: "feature.a", SupportedMin: 1, SupportedMax: 3}, {Name: "feature.b", SupportedMin: 1, SupportedMax: 3}}},
		featureUpdateResults: []ClusterFeatureUpdateResult{{Name: "feature.a"}},
		featureUpdateErr:     errors.New("Kafka rejected one feature update"),
	}
	service := NewService(fakeFactory{admin: admin})
	cfg := ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: time.Second}
	plan, err := service.PlanClusterFeatureUpdates(context.Background(), cfg, []ClusterFeatureUpdate{{Name: "feature.a", MaxVersionLevel: 2}, {Name: "feature.b", MaxVersionLevel: 2}})
	if err != nil {
		t.Fatal(err)
	}
	result, err := service.UpdateClusterFeatures(context.Background(), cfg, UpdateClusterFeaturesRequest{Plan: plan})
	if err == nil || result.Status != OperationStatusPartial || len(result.Targets) != 2 || result.Targets[0].Status != OperationStatusSubmitted || result.Targets[1].Error == nil {
		t.Fatalf("result=%#v err=%v", result, err)
	}
}

func TestServicePlansClusterFeatureDowngradeAndDeletion(t *testing.T) {
	admin := &fakeAdmin{featureLevels: ClusterFeatureLevels{Epoch: 9, Features: []ClusterFeatureLevel{{Name: "transaction.version", SupportedMin: 0, SupportedMax: 2, Finalized: true, FinalizedMax: 2, BrokerCount: 3}}}}
	service := NewService(fakeFactory{admin: admin})
	cfg := ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: time.Second}

	for _, target := range []int16{1, 0} {
		plan, err := service.PlanClusterFeatureUpdates(context.Background(), cfg, []ClusterFeatureUpdate{{Name: "transaction.version", MaxVersionLevel: target, AllowDowngrade: true}})
		if err != nil || len(plan.Updates) != 1 || plan.Updates[0].TargetLevel != target || !plan.Updates[0].AllowDowngrade {
			t.Fatalf("target=%d plan=%#v err=%v", target, plan, err)
		}
	}
}

func TestServiceNormalizesDowngradeFlagForClusterFeatureUpgrade(t *testing.T) {
	admin := &fakeAdmin{featureLevels: ClusterFeatureLevels{Epoch: 9, Features: []ClusterFeatureLevel{{Name: "kraft.version", SupportedMin: 0, SupportedMax: 1, BrokerCount: 3}}}}
	service := NewService(fakeFactory{admin: admin})
	cfg := ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: time.Second}

	plan, err := service.PlanClusterFeatureUpdates(context.Background(), cfg, []ClusterFeatureUpdate{{Name: "kraft.version", MaxVersionLevel: 1, AllowDowngrade: true}})
	if err != nil || len(plan.Updates) != 1 || plan.Updates[0].AllowDowngrade {
		t.Fatalf("plan=%#v err=%v", plan, err)
	}
	admin.featureUpdateResults = []ClusterFeatureUpdateResult{{Name: "kraft.version"}}
	result, err := service.UpdateClusterFeatures(context.Background(), cfg, UpdateClusterFeaturesRequest{Plan: plan})
	if err != nil || result.Status != OperationStatusSubmitted || len(admin.featureUpdates) != 1 || admin.featureUpdates[0].AllowDowngrade {
		t.Fatalf("result=%#v updates=%#v err=%v", result, admin.featureUpdates, err)
	}
}

func TestServiceClusterFeatureTransportFailureIsOutcomeUnknown(t *testing.T) {
	admin := &fakeAdmin{
		featureLevels:    ClusterFeatureLevels{Epoch: 4, Features: []ClusterFeatureLevel{{Name: "transaction.version", SupportedMin: 0, SupportedMax: 2, Finalized: true, FinalizedMax: 1, BrokerCount: 3}}},
		featureUpdateErr: context.DeadlineExceeded,
	}
	service := NewService(fakeFactory{admin: admin})
	cfg := ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}, Timeout: time.Second}
	plan, err := service.PlanClusterFeatureUpdates(context.Background(), cfg, []ClusterFeatureUpdate{{Name: "transaction.version", MaxVersionLevel: 2}})
	if err != nil {
		t.Fatal(err)
	}
	result, err := service.UpdateClusterFeatures(context.Background(), cfg, UpdateClusterFeaturesRequest{Plan: plan})
	if err == nil || result.Status != OperationStatusOutcomeUnknown || len(result.Targets) != 1 || result.Targets[0].Error == nil || !result.Targets[0].Error.OutcomeUnknown {
		t.Fatalf("result=%#v err=%v", result, err)
	}
}
