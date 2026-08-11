package operations

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestReassignmentManagerIdempotencyCallsKafkaOnce(t *testing.T) {
	store := newMemoryOperationStore()
	operator := &fakeReassignmentOperator{}
	manager := newTestManager(t, store, operator)
	identity := testIdentity()
	plan := testPlan()

	first, created, err := manager.SubmitAlter(context.Background(), identity, plan)
	if err != nil || !created || first.Status != storage.OperationSubmitted {
		t.Fatalf("first submit record=%#v created=%v err=%v", first, created, err)
	}
	second, created, err := manager.SubmitAlter(context.Background(), identity, plan)
	if err != nil || created || second.ID != first.ID {
		t.Fatalf("duplicate record=%#v created=%v err=%v", second, created, err)
	}
	if operator.alterCalls != 1 {
		t.Fatalf("alter calls=%d, want 1", operator.alterCalls)
	}
}

func TestReassignmentManagerPersistsAfterRequestContextCancellation(t *testing.T) {
	store := newMemoryOperationStore()
	operator := &fakeReassignmentOperator{topics: []kafka.TopicDetail{{Name: "orders", Partitions: []kafka.PartitionDetail{{ID: 0, Leader: 2, Replicas: []int32{1, 2}}}}}}
	manager := newTestManager(t, store, operator)
	requestCtx, cancel := context.WithCancel(context.Background())
	cancel()

	record, created, err := manager.SubmitUncleanLeaders(requestCtx, testIdentity(), kafka.ElectUncleanLeadersRequest{Topic: "orders", Partitions: []int32{0}})
	if err != nil || !created || record.ID == "" || record.Status != storage.OperationSubmitted {
		t.Fatalf("record=%#v created=%v err=%v", record, created, err)
	}
}

func TestReassignmentManagerPersistsOutcomeUnknownWithFreshContext(t *testing.T) {
	store := newMemoryOperationStore()
	operator := &fakeReassignmentOperator{uncleanWaitForDeadline: true}
	manager, err := NewReassignmentManager(ReassignmentManagerOptions{
		Operations: store,
		Clusters:   fakeClusterStore{cluster: storage.Cluster{ID: "local", Name: "Local", BootstrapServers: "localhost:9092", KafkaVersion: "4.0.0", Enabled: true}},
		Kafka:      operator, KafkaTimeout: 20 * time.Millisecond, PollInterval: time.Hour, DisableBackground: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(manager.Close)

	record, created, submitErr := manager.SubmitUncleanLeaders(context.Background(), testIdentity(), kafka.ElectUncleanLeadersRequest{Topic: "orders", Partitions: []int32{0}})
	if submitErr == nil || !created || record.ID == "" || record.Status != storage.OperationOutcomeUnknown {
		t.Fatalf("record=%#v created=%v err=%v", record, created, submitErr)
	}
	persisted, getErr := store.GetOperation(context.Background(), record.ID)
	if getErr != nil || persisted.Status != storage.OperationOutcomeUnknown {
		t.Fatalf("persisted=%#v err=%v", persisted, getErr)
	}
}

func TestOperationManagerBrokerConfigIsDurableIdempotentAndRedacted(t *testing.T) {
	store := newMemoryOperationStore()
	operator := &fakeReassignmentOperator{}
	manager := newTestManager(t, store, operator)
	request := kafka.AlterBrokerConfigsRequest{BrokerIDs: []int32{2, 1}, Set: map[string]string{"ssl.keystore.password": "do-not-store", "num.io.threads": "8"}, Delete: []string{"log.cleaner.threads"}}

	first, firstResult, created, err := manager.SubmitBrokerConfigs(context.Background(), testIdentity(), request)
	if err != nil || !created || first.Status != storage.OperationSucceeded {
		t.Fatalf("first submit record=%#v created=%v err=%v", first, created, err)
	}
	second, secondResult, created, err := manager.SubmitBrokerConfigs(context.Background(), testIdentity(), request)
	if err != nil || created || second.ID != first.ID || operator.brokerConfigCalls != 1 || secondResult.Status != firstResult.Status || len(secondResult.Targets) != 1 {
		t.Fatalf("duplicate record=%#v created=%v calls=%d err=%v", second, created, operator.brokerConfigCalls, err)
	}
	if strings.Contains(first.TargetJSON, "do-not-store") || !strings.Contains(first.TargetJSON, "ssl.keystore.password") {
		t.Fatalf("unexpected sanitized target %s", first.TargetJSON)
	}
	changed := request
	changed.Delete = append(changed.Delete, "num.network.threads")
	_, _, created, err = manager.SubmitBrokerConfigs(context.Background(), testIdentity(), changed)
	if err == nil || created || operator.brokerConfigCalls != 1 {
		t.Fatalf("changed payload reused key: created=%v calls=%d err=%v", created, operator.brokerConfigCalls, err)
	}
}

func TestOperationManagerBrokerConfigRestartDoesNotBlindlyRetry(t *testing.T) {
	store := newMemoryOperationStore()
	operator := &fakeReassignmentOperator{}
	manager := newTestManager(t, store, operator)
	record := storage.OperationRecord{ID: "broker-running", IdempotencyKey: "broker-key", PrincipalSource: "local-root", PrincipalID: "root", ClusterID: "local", Operation: OperationBrokerConfig, Status: storage.OperationRequested, TargetJSON: `{"kind":"broker_config","broker_ids":[1],"set_keys":["num.io.threads"]}`}
	record, _, _ = store.CreateOperation(context.Background(), record)
	record, _ = store.UpdateOperation(context.Background(), record.ID, storage.OperationRunning, "", "")

	manager.reconcileOne(context.Background(), record)
	updated, _ := store.GetOperation(context.Background(), record.ID)
	if updated.Status != storage.OperationOutcomeUnknown || operator.brokerConfigCalls != 0 {
		t.Fatalf("record=%#v calls=%d", updated, operator.brokerConfigCalls)
	}
}

func TestOperationManagerPreservesPartialAndUnknownTypedResults(t *testing.T) {
	tests := []struct {
		name       string
		result     kafka.OperationResult
		err        error
		wantStatus storage.OperationStatus
	}{
		{
			name: "partial",
			result: kafka.NewOperationResult(OperationBrokerConfig, []kafka.TargetResult{
				{Target: kafka.OperationTarget{Type: "broker_config", Name: "broker:1"}, Status: kafka.OperationStatusSucceeded},
				{Target: kafka.OperationTarget{Type: "broker_config", Name: "broker:2"}, Status: kafka.OperationStatusFailed, Error: &kafka.OperationError{Code: kafka.ErrorCodeAuthorization, Operation: OperationBrokerConfig, Err: errors.New("denied")}},
			}),
			err:        &kafka.OperationError{Code: kafka.ErrorCodePartial, Operation: OperationBrokerConfig, Err: errors.New("one target failed")},
			wantStatus: storage.OperationPartial,
		},
		{
			name: "outcome unknown",
			result: kafka.NewOperationResult(OperationBrokerConfig, []kafka.TargetResult{
				{Target: kafka.OperationTarget{Type: "broker_config", Name: "broker:1"}, Status: kafka.OperationStatusOutcomeUnknown, Error: &kafka.OperationError{Code: kafka.ErrorCodeTimeout, Operation: OperationBrokerConfig, OutcomeUnknown: true, Err: errors.New("timeout")}},
			}),
			err:        &kafka.OperationError{Code: kafka.ErrorCodeTimeout, Operation: OperationBrokerConfig, OutcomeUnknown: true, Err: errors.New("timeout")},
			wantStatus: storage.OperationOutcomeUnknown,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store := newMemoryOperationStore()
			operator := &fakeReassignmentOperator{brokerConfigResult: &test.result, brokerConfigErr: test.err}
			manager := newTestManager(t, store, operator)
			record, result, created, err := manager.SubmitBrokerConfigs(context.Background(), testIdentity(), kafka.AlterBrokerConfigsRequest{BrokerIDs: []int32{1, 2}, Set: map[string]string{"num.io.threads": "8"}})
			if err == nil || !created || record.Status != test.wantStatus || result.Status != test.result.Status {
				t.Fatalf("record=%#v result=%#v created=%v err=%v", record, result, created, err)
			}
			if !strings.Contains(record.ResultJSON, `"targets"`) || !strings.Contains(record.ResultJSON, string(test.result.Status)) {
				t.Fatalf("durable result lost typed targets: %s", record.ResultJSON)
			}
		})
	}
}

func TestOperationManagerTopicMutationsAreDurableAndRedacted(t *testing.T) {
	store := newMemoryOperationStore()
	operator := &fakeReassignmentOperator{}
	manager := newTestManager(t, store, operator)
	identity := testIdentity()

	created, _, _, err := manager.SubmitCreateTopic(context.Background(), identity, kafka.CreateTopicRequest{Name: "orders", Partitions: 3, ReplicationFactor: 2, Configs: map[string]string{"cleanup.policy": "secret-value"}})
	if err != nil || created.Status != storage.OperationSucceeded || strings.Contains(created.TargetJSON, "secret-value") || !strings.Contains(created.TargetJSON, "cleanup.policy") {
		t.Fatalf("create record=%#v err=%v", created, err)
	}
	identity.IdempotencyKey = "partitions-1"
	if _, _, _, err = manager.SubmitCreatePartitions(context.Background(), identity, kafka.CreatePartitionsRequest{Name: "orders", TotalPartitions: 6}); err != nil {
		t.Fatal(err)
	}
	identity.IdempotencyKey = "config-1"
	configured, _, _, err := manager.SubmitAlterTopicConfigs(context.Background(), identity, kafka.AlterTopicConfigsRequest{Name: "orders", Configs: map[string]string{"retention.ms": "another-secret"}, DeleteKeys: []string{"cleanup.policy"}})
	if err != nil || strings.Contains(configured.TargetJSON, "another-secret") {
		t.Fatalf("config record=%#v err=%v", configured, err)
	}
	identity.IdempotencyKey = "delete-1"
	if _, _, _, err = manager.SubmitDeleteTopic(context.Background(), identity, kafka.DeleteTopicRequest{Name: "orders"}); err != nil {
		t.Fatal(err)
	}
	if operator.topicMutationCalls != 4 {
		t.Fatalf("topic mutation calls=%d", operator.topicMutationCalls)
	}
}

func TestOperationManagerQuotaIsIdempotentAndReconciles(t *testing.T) {
	store := newMemoryOperationStore()
	operator := &fakeReassignmentOperator{}
	manager := newTestManager(t, store, operator)
	request := kafka.AlterClientQuotaRequest{Entity: []kafka.ClientQuotaEntityComponent{{Type: "user", Match: "default"}}, ConfigKey: "producer_byte_rate", Value: 1024}
	record, _, created, err := manager.SubmitAlterClientQuota(context.Background(), testIdentity(), request)
	if err != nil || !created || record.Status != storage.OperationSucceeded {
		t.Fatalf("record=%#v created=%v err=%v", record, created, err)
	}
	if _, _, created, err = manager.SubmitAlterClientQuota(context.Background(), testIdentity(), request); err != nil || created || operator.quotaMutationCalls != 1 {
		t.Fatalf("duplicate created=%v calls=%d err=%v", created, operator.quotaMutationCalls, err)
	}

	unknown := record
	unknown.ID, unknown.IdempotencyKey, unknown.Status = "quota-running", "quota-running-key", storage.OperationRequested
	unknown, _, _ = store.CreateOperation(context.Background(), unknown)
	unknown, _ = store.UpdateOperation(context.Background(), unknown.ID, storage.OperationRunning, "", "")
	operator.quotas = []kafka.ClientQuota{{Components: request.Entity, ConfigKey: request.ConfigKey, Value: request.Value}}
	manager.reconcileOne(context.Background(), unknown)
	updated, _ := store.GetOperation(context.Background(), unknown.ID)
	if updated.Status != storage.OperationSucceeded {
		t.Fatalf("reconciled record=%#v", updated)
	}
}

func TestOperationManagerACLCreateDeleteReconcileExactBindings(t *testing.T) {
	store := newMemoryOperationStore()
	binding := kafka.ACLBinding{ResourceType: "Topic", ResourceName: "orders", PatternType: "Literal", Principal: "User:reader", Host: "*", Operation: "Read", PermissionType: "Allow"}
	operator := &fakeReassignmentOperator{}
	manager := newTestManager(t, store, operator)
	identity := testIdentity()
	created, _, _, err := manager.SubmitCreateACLs(context.Background(), identity, kafka.CreateACLBatchRequest{Bindings: []kafka.ACLBinding{binding}})
	if err != nil || created.Status != storage.OperationSucceeded {
		t.Fatalf("create=%#v err=%v", created, err)
	}
	identity.IdempotencyKey = "acl-delete-1"
	deleted, _, _, err := manager.SubmitDeleteACLs(context.Background(), identity, kafka.DeleteACLRequest{Binding: binding}, []kafka.ACLBinding{binding})
	if err != nil || deleted.Status != storage.OperationSucceeded {
		t.Fatalf("delete=%#v err=%v", deleted, err)
	}
	unknown := deleted
	unknown.ID, unknown.IdempotencyKey, unknown.Status = "acl-delete-running", "acl-delete-running-key", storage.OperationRequested
	unknown, _, _ = store.CreateOperation(context.Background(), unknown)
	unknown, _ = store.UpdateOperation(context.Background(), unknown.ID, storage.OperationRunning, "", "")
	operator.acls = nil
	manager.reconcileOne(context.Background(), unknown)
	updated, _ := store.GetOperation(context.Background(), unknown.ID)
	if updated.Status != storage.OperationSucceeded || operator.aclMutationCalls != 2 {
		t.Fatalf("updated=%#v calls=%d", updated, operator.aclMutationCalls)
	}
}

func TestOperationManagerSCRAMRedactsPasswordAndReconciles(t *testing.T) {
	store := newMemoryOperationStore()
	operator := &fakeReassignmentOperator{}
	manager := newTestManager(t, store, operator)
	request := kafka.UpsertSCRAMCredentialRequest{User: "app", Mechanism: "SCRAM-SHA-512", Iterations: 4096, Password: []byte("do-not-persist")}
	record, _, _, err := manager.SubmitUpsertSCRAM(context.Background(), testIdentity(), request)
	if err != nil || strings.Contains(record.TargetJSON, "do-not-persist") || !strings.Contains(record.TargetJSON, "4096") {
		t.Fatalf("record=%#v err=%v", record, err)
	}
	unknown := record
	unknown.ID, unknown.IdempotencyKey, unknown.Status = "scram-running", "scram-running-key", storage.OperationRequested
	unknown, _, _ = store.CreateOperation(context.Background(), unknown)
	unknown, _ = store.UpdateOperation(context.Background(), unknown.ID, storage.OperationRunning, "", "")
	operator.scram = []kafka.SCRAMCredential{{User: request.User, Mechanism: request.Mechanism, Iterations: request.Iterations}}
	manager.reconcileOne(context.Background(), unknown)
	updated, _ := store.GetOperation(context.Background(), unknown.ID)
	if updated.Status != storage.OperationSucceeded {
		t.Fatalf("updated=%#v", updated)
	}
	identity := testIdentity()
	identity.IdempotencyKey = "scram-delete-1"
	if _, _, _, err = manager.SubmitDeleteSCRAM(context.Background(), identity, kafka.DeleteSCRAMCredentialRequest{User: request.User, Mechanism: request.Mechanism}); err != nil || operator.scramMutationCalls != 2 {
		t.Fatalf("delete calls=%d err=%v", operator.scramMutationCalls, err)
	}
}

func TestOperationManagerDeleteRecordsReconcilesOldestOffsets(t *testing.T) {
	store := newMemoryOperationStore()
	operator := &fakeReassignmentOperator{}
	manager := newTestManager(t, store, operator)
	request := kafka.DeleteRecordsRequest{Topic: "orders", Partitions: []kafka.DeleteRecordsPartitionRequest{{Partition: 0, BeforeOffset: 42}}}
	record, _, _, err := manager.SubmitDeleteRecords(context.Background(), testIdentity(), request)
	if err != nil || record.Status != storage.OperationSubmitted {
		t.Fatalf("record=%#v err=%v", record, err)
	}
	unknown := record
	unknown.ID, unknown.IdempotencyKey, unknown.Status = "records-running", "records-running-key", storage.OperationRequested
	unknown, _, _ = store.CreateOperation(context.Background(), unknown)
	unknown, _ = store.UpdateOperation(context.Background(), unknown.ID, storage.OperationRunning, "", "")
	operator.deleteRecordsPreview = kafka.DeleteRecordsResult{Topic: "orders", PreviewOnly: true, Partitions: []kafka.DeleteRecordsPartitionResult{{Partition: 0, CurrentOldest: 42, BeforeOffset: 42}}}
	manager.reconcileOne(context.Background(), unknown)
	updated, _ := store.GetOperation(context.Background(), unknown.ID)
	if updated.Status != storage.OperationSucceeded || operator.deleteRecordsCalls != 2 {
		t.Fatalf("updated=%#v calls=%d", updated, operator.deleteRecordsCalls)
	}
}

func TestOperationManagerProduceRedactsPayloadAndDoesNotRetry(t *testing.T) {
	store := newMemoryOperationStore()
	operator := &fakeReassignmentOperator{}
	manager := newTestManager(t, store, operator)
	request := kafka.ProduceMessageRequest{Topic: "orders", Key: []byte("private-key"), Value: []byte("private-value"), Headers: map[string][]byte{"trace": []byte("private-header")}, Partition: -1}
	record, result, _, err := manager.SubmitProduceMessage(context.Background(), testIdentity(), request)
	if err != nil || result.Offset != 42 || strings.Contains(record.TargetJSON, "private") || !strings.Contains(record.TargetJSON, `"value_bytes":13`) {
		t.Fatalf("record=%#v result=%#v err=%v", record, result, err)
	}
	unknown := record
	unknown.ID, unknown.IdempotencyKey, unknown.Status = "produce-running", "produce-running-key", storage.OperationRequested
	unknown, _, _ = store.CreateOperation(context.Background(), unknown)
	unknown, _ = store.UpdateOperation(context.Background(), unknown.ID, storage.OperationRunning, "", "")
	manager.reconcileOne(context.Background(), unknown)
	updated, _ := store.GetOperation(context.Background(), unknown.ID)
	if updated.Status != storage.OperationOutcomeUnknown || operator.produceCalls != 1 {
		t.Fatalf("updated=%#v calls=%d", updated, operator.produceCalls)
	}
	identity := testIdentity()
	identity.IdempotencyKey = "produce-batch-1"
	if _, _, _, err = manager.SubmitProduceMessageBatch(context.Background(), identity, kafka.ProduceMessageBatchRequest{Messages: []kafka.ProduceMessageRequest{request}}); err != nil || operator.produceBatchCalls != 1 {
		t.Fatalf("batch calls=%d err=%v", operator.produceBatchCalls, err)
	}
}

func TestReassignmentManagerReconcilesCompletedAlter(t *testing.T) {
	store := newMemoryOperationStore()
	operator := &fakeReassignmentOperator{topics: []kafka.TopicDetail{{Name: "orders", Partitions: []kafka.PartitionDetail{{ID: 0, Replicas: []int32{2, 3}}}}}}
	manager := newTestManager(t, store, operator)
	record, _, err := manager.SubmitAlter(context.Background(), testIdentity(), testPlan())
	if err != nil {
		t.Fatal(err)
	}

	manager.reconcileOne(context.Background(), record)
	updated, _ := store.GetOperation(context.Background(), record.ID)
	if updated.Status != storage.OperationSucceeded {
		t.Fatalf("status=%s, want succeeded", updated.Status)
	}
}

func TestReassignmentManagerReconcilesCancelledPartitions(t *testing.T) {
	store := newMemoryOperationStore()
	operator := &fakeReassignmentOperator{}
	manager := newTestManager(t, store, operator)
	record, _, err := manager.SubmitCancel(context.Background(), testIdentity(), kafka.CancelPartitionReassignmentsRequest{Topic: "orders", Partitions: []int32{0}})
	if err != nil {
		t.Fatal(err)
	}

	manager.reconcileOne(context.Background(), record)
	updated, _ := store.GetOperation(context.Background(), record.ID)
	if updated.Status != storage.OperationSucceeded {
		t.Fatalf("status=%s, want succeeded", updated.Status)
	}
}

func TestReassignmentManagerPreservesUnknownOutcomeForRecovery(t *testing.T) {
	store := newMemoryOperationStore()
	unknown := &kafka.OperationError{Code: kafka.ErrorCodeTimeout, Operation: OperationReassignmentAlter, Retriable: true, OutcomeUnknown: true, Err: errors.New("deadline")}
	operator := &fakeReassignmentOperator{alterErr: unknown, active: []kafka.PartitionReassignment{{Topic: "orders", Partition: 0}}}
	manager := newTestManager(t, store, operator)
	record, _, err := manager.SubmitAlter(context.Background(), testIdentity(), testPlan())
	if err == nil || record.Status != storage.OperationOutcomeUnknown {
		t.Fatalf("record=%#v err=%v", record, err)
	}

	manager.reconcileOne(context.Background(), record)
	updated, _ := store.GetOperation(context.Background(), record.ID)
	if updated.Status != storage.OperationSubmitted {
		t.Fatalf("status=%s, want submitted after observing active reassignment", updated.Status)
	}
}

func TestReassignmentManagerRejectsStalePreviewBeforeMutation(t *testing.T) {
	store := newMemoryOperationStore()
	operator := &fakeReassignmentOperator{plan: kafka.PartitionReassignmentPlan{Topic: "orders", Changes: []kafka.PartitionReassignmentPlanChange{{Partition: 0, CurrentReplicas: []int32{9, 10}, TargetReplicas: []int32{2, 3}}}}}
	manager := newTestManager(t, store, operator)
	record, created, err := manager.SubmitAlter(context.Background(), testIdentity(), testPlan())
	if err == nil || !created || record.Status != storage.OperationFailed {
		t.Fatalf("record=%#v created=%v err=%v", record, created, err)
	}
	if operator.alterCalls != 0 {
		t.Fatalf("stale preview invoked mutation %d times", operator.alterCalls)
	}
}

func TestReassignmentManagerReconcilesPreferredLeader(t *testing.T) {
	store := newMemoryOperationStore()
	operator := &fakeReassignmentOperator{topics: []kafka.TopicDetail{{Name: "orders", Partitions: []kafka.PartitionDetail{{ID: 0, Leader: 2, Replicas: []int32{2, 3}}}}}}
	manager := newTestManager(t, store, operator)
	record, created, err := manager.SubmitPreferredLeaders(context.Background(), testIdentity(), kafka.ElectPreferredLeadersRequest{Topic: "orders", Partitions: []int32{0}})
	if err != nil || !created || operator.electCalls != 1 {
		t.Fatalf("record=%#v created=%v calls=%d err=%v", record, created, operator.electCalls, err)
	}
	manager.reconcileOne(context.Background(), record)
	updated, _ := store.GetOperation(context.Background(), record.ID)
	if updated.Status != storage.OperationSucceeded {
		t.Fatalf("status=%s, want succeeded", updated.Status)
	}
}

func TestReassignmentManagerReconcilesUncleanLeader(t *testing.T) {
	store := newMemoryOperationStore()
	operator := &fakeReassignmentOperator{topics: []kafka.TopicDetail{{Name: "orders", Partitions: []kafka.PartitionDetail{{ID: 0, Leader: 2, Replicas: []int32{1, 2}}}}}}
	manager := newTestManager(t, store, operator)
	record, created, err := manager.SubmitUncleanLeaders(context.Background(), testIdentity(), kafka.ElectUncleanLeadersRequest{Topic: "orders", Partitions: []int32{0}})
	if err != nil || !created {
		t.Fatalf("record=%#v created=%v err=%v", record, created, err)
	}
	manager.reconcileOne(context.Background(), record)
	updated, _ := store.GetOperation(context.Background(), record.ID)
	if updated.Status != storage.OperationSucceeded || !strings.Contains(updated.ResultJSON, "produced partition leaders") {
		t.Fatalf("operation after reconcile = %#v", updated)
	}
}

func TestReassignmentManagerPersistsAndReconcilesClusterFeatures(t *testing.T) {
	store := newMemoryOperationStore()
	plan := kafka.ClusterFeatureUpdatePlan{Epoch: 4, Updates: []kafka.ClusterFeaturePlannedUpdate{{Name: "metadata.version", SupportedMin: 1, SupportedMax: 5, CurrentFinalized: 3, TargetLevel: 4}}}
	operator := &fakeReassignmentOperator{featurePlan: plan, featureLevels: kafka.ClusterFeatureLevels{Epoch: 5, Features: []kafka.ClusterFeatureLevel{{Name: "metadata.version", Finalized: true, FinalizedMax: 4}}}}
	manager := newTestManager(t, store, operator)
	record, created, err := manager.SubmitClusterFeatureUpdates(context.Background(), testIdentity(), plan)
	if err != nil || !created || record.Status != storage.OperationSubmitted {
		t.Fatalf("record=%#v created=%v err=%v", record, created, err)
	}
	if operator.featurePlanCalls != 0 {
		t.Fatalf("manager duplicated service feature preview %d times", operator.featurePlanCalls)
	}
	manager.reconcileOne(context.Background(), record)
	updated, _ := store.GetOperation(context.Background(), record.ID)
	if updated.Status != storage.OperationSucceeded {
		t.Fatalf("status=%s, want succeeded", updated.Status)
	}
}

func TestReassignmentManagerPersistsPartialClusterFeatureResultWithError(t *testing.T) {
	store := newMemoryOperationStore()
	plan := kafka.ClusterFeatureUpdatePlan{Epoch: 4, Updates: []kafka.ClusterFeaturePlannedUpdate{{Name: "feature.a", SupportedMin: 0, SupportedMax: 2, CurrentFinalized: 2, TargetLevel: 1, AllowDowngrade: true}, {Name: "metadata.version", SupportedMin: 7, SupportedMax: 26, CurrentFinalized: 26, TargetLevel: 25, AllowDowngrade: true}}}
	partial := kafka.NewOperationResult(OperationClusterFeatures, []kafka.TargetResult{
		{Target: kafka.OperationTarget{Type: "cluster_feature", Name: "feature.a"}, Status: kafka.OperationStatusSubmitted},
		{Target: kafka.OperationTarget{Type: "cluster_feature", Name: "metadata.version"}, Status: kafka.OperationStatusFailed, Error: &kafka.OperationError{Code: kafka.ErrorCodeInvalidRequest, Operation: OperationClusterFeatures, Err: errors.New("invalid update version")}},
	})
	operator := &fakeReassignmentOperator{featurePlan: plan, featureResult: &partial, featureErr: errors.New("one feature update failed")}
	manager := newTestManager(t, store, operator)
	record, created, err := manager.SubmitClusterFeatureUpdates(context.Background(), testIdentity(), plan)
	if err == nil || !created || record.Status != storage.OperationPartial || !strings.Contains(record.ResultJSON, `"status":"partial"`) || !strings.Contains(record.ResultJSON, `"name":"metadata.version"`) {
		t.Fatalf("record=%#v created=%v err=%v", record, created, err)
	}
}

func newTestManager(t *testing.T, store *memoryOperationStore, operator *fakeReassignmentOperator) *ReassignmentManager {
	t.Helper()
	manager, err := NewReassignmentManager(ReassignmentManagerOptions{
		Operations: store,
		Clusters:   fakeClusterStore{cluster: storage.Cluster{ID: "local", Name: "Local", BootstrapServers: "localhost:9092", KafkaVersion: "4.0.0", Enabled: true}},
		Kafka:      operator, KafkaTimeout: time.Second, PollInterval: time.Hour, DisableBackground: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(manager.Close)
	return manager
}

func TestReconcileFailsOperationWhenClusterWasDeleted(t *testing.T) {
	store := newMemoryOperationStore()
	record, _, err := store.CreateOperation(context.Background(), storage.OperationRecord{
		ID: "orphan-1", PrincipalSource: "local-root", PrincipalID: "root",
		ClusterID: "deleted", ClusterName: "Deleted", Operation: OperationACLCreate,
		TargetJSON: `{"kind":"acl_create","bindings":[{"resource_type":"TOPIC","resource_name":"orders"}]}`,
	})
	if err != nil {
		t.Fatal(err)
	}
	record, err = store.UpdateOperation(context.Background(), record.ID, storage.OperationSubmitted, "", "")
	if err != nil {
		t.Fatal(err)
	}
	manager, err := NewReassignmentManager(ReassignmentManagerOptions{
		Operations: store, Clusters: fakeClusterStore{err: storage.ErrNotFound}, Kafka: &fakeReassignmentOperator{},
		KafkaTimeout: time.Second, PollInterval: time.Hour, DisableBackground: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close()

	manager.reconcileOne(context.Background(), record)
	updated, err := store.GetOperation(context.Background(), record.ID)
	if err != nil {
		t.Fatal(err)
	}
	if updated.Status != storage.OperationFailed || !strings.Contains(updated.ErrorMessage, "cluster no longer exists") {
		t.Fatalf("orphan operation = %#v", updated)
	}
}

func testIdentity() RequestIdentity {
	return RequestIdentity{PrincipalSource: "local-root", PrincipalID: "root", ClusterID: "local", ClusterName: "Local", IdempotencyKey: "request-1"}
}

func testPlan() kafka.PartitionReassignmentPlan {
	return kafka.PartitionReassignmentPlan{Topic: "orders", Changes: []kafka.PartitionReassignmentPlanChange{{Partition: 0, CurrentReplicas: []int32{1, 2}, TargetReplicas: []int32{2, 3}}}}
}

type memoryOperationStore struct {
	mu      sync.Mutex
	records map[string]storage.OperationRecord
	keys    map[string]string
}

func newMemoryOperationStore() *memoryOperationStore {
	return &memoryOperationStore{records: map[string]storage.OperationRecord{}, keys: map[string]string{}}
}

func (s *memoryOperationStore) CreateOperation(ctx context.Context, record storage.OperationRecord) (storage.OperationRecord, bool, error) {
	if err := ctx.Err(); err != nil {
		return storage.OperationRecord{}, false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	key := record.PrincipalSource + "\x00" + record.PrincipalID + "\x00" + record.ClusterID + "\x00" + record.Operation + "\x00" + record.IdempotencyKey
	if id := s.keys[key]; id != "" {
		return s.records[id], false, nil
	}
	now := time.Now().UTC()
	record.Status, record.CreatedAt, record.UpdatedAt = storage.OperationRequested, now, now
	s.records[record.ID], s.keys[key] = record, record.ID
	return record, true, nil
}

func (s *memoryOperationStore) GetOperation(_ context.Context, id string) (storage.OperationRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	record, ok := s.records[id]
	if !ok {
		return storage.OperationRecord{}, storage.ErrNotFound
	}
	return record, nil
}

func (s *memoryOperationStore) ListRecoverableOperations(_ context.Context, _ int) ([]storage.OperationRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := make([]storage.OperationRecord, 0, len(s.records))
	for _, record := range s.records {
		if record.Status == storage.OperationRequested || record.Status == storage.OperationRunning || record.Status == storage.OperationSubmitted || record.Status == storage.OperationOutcomeUnknown {
			result = append(result, record)
		}
	}
	return result, nil
}

func (s *memoryOperationStore) UpdateOperation(ctx context.Context, id string, status storage.OperationStatus, resultJSON, errorMessage string) (storage.OperationRecord, error) {
	if err := ctx.Err(); err != nil {
		return storage.OperationRecord{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	record, ok := s.records[id]
	if !ok {
		return storage.OperationRecord{}, storage.ErrNotFound
	}
	record.Status, record.ErrorMessage, record.UpdatedAt = status, errorMessage, time.Now().UTC()
	if resultJSON != "" {
		record.ResultJSON = resultJSON
	}
	s.records[id] = record
	return record, nil
}
