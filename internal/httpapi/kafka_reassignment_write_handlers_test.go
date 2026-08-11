package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/operations"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestReassignmentPlanResponseUsesEmptyReplicaArrays(t *testing.T) {
	response := reassignmentPlanResponse(kafka.PartitionReassignmentPlan{
		Topic:   "orders",
		Changes: []kafka.PartitionReassignmentPlanChange{{Partition: 0}},
	}, "token", time.Now())
	payload, err := json.Marshal(response)
	if err != nil {
		t.Fatalf("marshal response: %v", err)
	}
	for _, field := range []string{`"current_replicas":[]`, `"target_replicas":[]`, `"adding_replicas":[]`, `"removing_replicas":[]`} {
		if !strings.Contains(string(payload), field) {
			t.Fatalf("response %s does not contain %s", payload, field)
		}
	}
}

func TestReassignmentPreviewAndStartRequirePreviewConfirmationAndIdempotency(t *testing.T) {
	plan := kafka.PartitionReassignmentPlan{Topic: "orders", Changes: []kafka.PartitionReassignmentPlanChange{{Partition: 0, CurrentReplicas: []int32{1, 2}, TargetReplicas: []int32{2, 3}, AddingReplicas: []int32{3}, RemovingReplicas: []int32{1}}}}
	kafkaReader := &fakeKafkaMetadataReader{reassignmentPlan: plan}
	manager := &fakeReassignmentManager{}
	auditStore := &fakeAuditStore{}
	mux := http.NewServeMux()
	New(Options{Kafka: kafkaReader, Audit: auditStore, ReassignmentOperations: manager, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}}).Register(mux)

	preview := httptest.NewRequest(http.MethodPost, "/api/v1/reassignments/preview", strings.NewReader(`{"topic":"orders","changes":[{"partition":0,"target_replicas":[2,3]}]}`))
	addCSRF(t, mux, preview)
	previewResponse := httptest.NewRecorder()
	mux.ServeHTTP(previewResponse, preview)
	if previewResponse.Code != http.StatusOK {
		t.Fatalf("preview status=%d body=%s", previewResponse.Code, previewResponse.Body.String())
	}
	var previewBody ReassignmentPlanResponse
	if err := json.Unmarshal(previewResponse.Body.Bytes(), &previewBody); err != nil || previewBody.PreviewToken == "" || len(previewBody.Changes) != 1 {
		t.Fatalf("preview body=%s err=%v", previewResponse.Body.String(), err)
	}

	missingKey := httptest.NewRequest(http.MethodPost, "/api/v1/reassignments/start", strings.NewReader(`{"preview_token":"`+previewBody.PreviewToken+`","confirm_topic":"orders"}`))
	addCSRF(t, mux, missingKey)
	missingKeyResponse := httptest.NewRecorder()
	mux.ServeHTTP(missingKeyResponse, missingKey)
	if missingKeyResponse.Code != http.StatusBadRequest || manager.alterCalls != 0 {
		t.Fatalf("missing key status=%d calls=%d", missingKeyResponse.Code, manager.alterCalls)
	}

	start := httptest.NewRequest(http.MethodPost, "/api/v1/reassignments/start", strings.NewReader(`{"preview_token":"`+previewBody.PreviewToken+`","confirm_topic":"orders"}`))
	start.Header.Set("Idempotency-Key", "reassign-1")
	addCSRF(t, mux, start)
	startResponse := httptest.NewRecorder()
	mux.ServeHTTP(startResponse, start)
	if startResponse.Code != http.StatusOK || manager.alterCalls != 1 || manager.lastIdentity.IdempotencyKey != "reassign-1" {
		t.Fatalf("start status=%d body=%s calls=%d identity=%#v", startResponse.Code, startResponse.Body.String(), manager.alterCalls, manager.lastIdentity)
	}
	for _, event := range auditStore.recorded {
		if event.Operation == "partition_reassignment.start.result" && event.Success && event.ErrorMessage != "" {
			t.Fatalf("successful result has error: %#v", event)
		}
	}
}

func TestReassignmentPreviewPreservesUnsupportedByClusterError(t *testing.T) {
	kafkaReader := &fakeKafkaMetadataReader{
		reassignmentPlan: kafka.PartitionReassignmentPlan{Topic: "orders"},
		reassignmentPlanErr: &kafka.OperationError{
			Code:      kafka.ErrorCodeUnsupportedByCluster,
			Operation: "partition_reassignment.plan",
			Err:       errors.New("partition reassignment requires Kafka 2.4.0+"),
		},
	}
	mux := http.NewServeMux()
	New(Options{Kafka: kafkaReader, Audit: &fakeAuditStore{}, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}}).Register(mux)

	request := httptest.NewRequest(http.MethodPost, "/api/v1/reassignments/preview", strings.NewReader(`{"topic":"orders","changes":[{"partition":0,"target_replicas":[2,3]}]}`))
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusConflict || !strings.Contains(response.Body.String(), `"code":"unsupported_by_cluster"`) || !strings.Contains(response.Body.String(), "Kafka 2.4.0+") {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
}

func TestReassignmentCancelRequiresExactPhrase(t *testing.T) {
	manager := &fakeReassignmentManager{}
	mux := http.NewServeMux()
	New(Options{Kafka: &fakeKafkaMetadataReader{}, Audit: &fakeAuditStore{}, ReassignmentOperations: manager, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}}).Register(mux)

	wrong := httptest.NewRequest(http.MethodPost, "/api/v1/reassignments/cancel", strings.NewReader(`{"topic":"orders","partitions":[1,0],"confirmation":"orders"}`))
	wrong.Header.Set("Idempotency-Key", "cancel-1")
	addCSRF(t, mux, wrong)
	wrongResponse := httptest.NewRecorder()
	mux.ServeHTTP(wrongResponse, wrong)
	if wrongResponse.Code != http.StatusBadRequest || manager.cancelCalls != 0 {
		t.Fatalf("wrong status=%d calls=%d", wrongResponse.Code, manager.cancelCalls)
	}

	valid := httptest.NewRequest(http.MethodPost, "/api/v1/reassignments/cancel", strings.NewReader(`{"topic":"orders","partitions":[1,0],"confirmation":"CANCEL orders:0,1"}`))
	valid.Header.Set("Idempotency-Key", "cancel-1")
	addCSRF(t, mux, valid)
	validResponse := httptest.NewRecorder()
	mux.ServeHTTP(validResponse, valid)
	if validResponse.Code != http.StatusOK || manager.cancelCalls != 1 || len(manager.lastCancel.Partitions) != 2 || manager.lastCancel.Partitions[0] != 0 {
		t.Fatalf("valid status=%d body=%s calls=%d request=%#v", validResponse.Code, validResponse.Body.String(), manager.cancelCalls, manager.lastCancel)
	}
}

type fakeReassignmentManager struct {
	alterCalls         int
	cancelCalls        int
	brokerConfigCalls  int
	topicMutationCalls int
	quotaMutationCalls int
	aclMutationCalls   int
	scramMutationCalls int
	deleteRecordsCalls int
	produceCalls       int
	produceBatchCalls  int
	lastProduce        kafka.ProduceMessageRequest
	lastProduceBatch   kafka.ProduceMessageBatchRequest
	lastIdentity       operations.RequestIdentity
	lastPlan           kafka.PartitionReassignmentPlan
	lastCancel         kafka.CancelPartitionReassignmentsRequest
	lastElection       kafka.ElectPreferredLeadersRequest
	electionCalls      int
	uncleanCalls       int
	lastUnclean        kafka.ElectUncleanLeadersRequest
	featureCalls       int
	consumerCalls      int
}

func (f *fakeReassignmentManager) SubmitPreferredLeaders(_ context.Context, identity operations.RequestIdentity, request kafka.ElectPreferredLeadersRequest) (storage.OperationRecord, bool, error) {
	f.electionCalls++
	f.lastIdentity, f.lastElection = identity, request
	return testDurableOperation("election-op", operations.OperationPreferredLeader), true, nil
}

func (f *fakeReassignmentManager) SubmitUncleanLeaders(_ context.Context, identity operations.RequestIdentity, request kafka.ElectUncleanLeadersRequest) (storage.OperationRecord, bool, error) {
	f.uncleanCalls++
	f.lastIdentity, f.lastUnclean = identity, request
	return storage.OperationRecord{ID: "op-unclean", Operation: operations.OperationUncleanLeader, Status: storage.OperationSubmitted}, true, nil
}
func (f *fakeReassignmentManager) SubmitClusterFeatureUpdates(_ context.Context, identity operations.RequestIdentity, _ kafka.ClusterFeatureUpdatePlan) (storage.OperationRecord, bool, error) {
	f.featureCalls++
	f.lastIdentity = identity
	return testDurableOperation("feature-op", operations.OperationClusterFeatures), true, nil
}
func (f *fakeReassignmentManager) SubmitConsumerOffsetReset(_ context.Context, identity operations.RequestIdentity, _ kafka.ResetConsumerGroupOffsetsRequest, _ kafka.ResetConsumerGroupOffsetsResult) (storage.OperationRecord, bool, error) {
	f.consumerCalls++
	f.lastIdentity = identity
	return testDurableOperation("reset-op", operations.OperationConsumerOffsetReset), true, nil
}
func (f *fakeReassignmentManager) SubmitConsumerOffsetDelete(_ context.Context, identity operations.RequestIdentity, _ kafka.DeleteConsumerGroupOffsetRequest) (storage.OperationRecord, bool, error) {
	f.consumerCalls++
	f.lastIdentity = identity
	return testDurableOperation("offset-delete-op", operations.OperationConsumerOffsetDelete), true, nil
}
func (f *fakeReassignmentManager) SubmitConsumerGroupDelete(_ context.Context, identity operations.RequestIdentity, _ kafka.DeleteConsumerGroupRequest) (storage.OperationRecord, bool, error) {
	f.consumerCalls++
	f.lastIdentity = identity
	return testDurableOperation("group-delete-op", operations.OperationConsumerGroupDelete), true, nil
}
func (f *fakeReassignmentManager) SubmitConsumerRemoveMembers(_ context.Context, identity operations.RequestIdentity, _ kafka.RemoveConsumerGroupMembersRequest) (storage.OperationRecord, bool, error) {
	f.consumerCalls++
	f.lastIdentity = identity
	return testDurableOperation("member-remove-op", operations.OperationConsumerRemoveMembers), true, nil
}

func (f *fakeReassignmentManager) SubmitBrokerConfigs(_ context.Context, identity operations.RequestIdentity, _ kafka.AlterBrokerConfigsRequest) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	f.lastIdentity = identity
	f.brokerConfigCalls++
	result := kafka.NewOperationResult(operations.OperationBrokerConfig, []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "broker_config", Name: "broker:1"}, Status: kafka.OperationStatusSucceeded}})
	return storage.OperationRecord{ID: "broker-config-operation", Operation: operations.OperationBrokerConfig, Status: storage.OperationSucceeded}, result, true, nil
}

func (f *fakeReassignmentManager) topicMutation(identity operations.RequestIdentity, operation string) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	f.lastIdentity, f.topicMutationCalls = identity, f.topicMutationCalls+1
	result := kafka.NewOperationResult(operation, []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "topic", Name: "orders"}, Status: kafka.OperationStatusSucceeded}})
	return storage.OperationRecord{ID: "topic-operation", Operation: operation, Status: storage.OperationSucceeded}, result, true, nil
}
func (f *fakeReassignmentManager) SubmitCreateTopic(_ context.Context, identity operations.RequestIdentity, _ kafka.CreateTopicRequest) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	return f.topicMutation(identity, operations.OperationTopicCreate)
}
func (f *fakeReassignmentManager) SubmitDeleteTopic(_ context.Context, identity operations.RequestIdentity, _ kafka.DeleteTopicRequest) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	return f.topicMutation(identity, operations.OperationTopicDelete)
}
func (f *fakeReassignmentManager) SubmitCreatePartitions(_ context.Context, identity operations.RequestIdentity, _ kafka.CreatePartitionsRequest) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	return f.topicMutation(identity, operations.OperationTopicPartitions)
}
func (f *fakeReassignmentManager) SubmitAlterTopicConfigs(_ context.Context, identity operations.RequestIdentity, _ kafka.AlterTopicConfigsRequest) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	return f.topicMutation(identity, operations.OperationTopicConfig)
}
func (f *fakeReassignmentManager) SubmitAlterClientQuota(_ context.Context, identity operations.RequestIdentity, request kafka.AlterClientQuotaRequest) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	f.lastIdentity, f.quotaMutationCalls = identity, f.quotaMutationCalls+1
	result := kafka.NewOperationResult(operations.OperationQuotaAlter, []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "client_quota", Name: request.ConfigKey}, Status: kafka.OperationStatusSucceeded}})
	return storage.OperationRecord{ID: "quota-operation", Operation: operations.OperationQuotaAlter, Status: storage.OperationSucceeded}, result, true, nil
}
func (f *fakeReassignmentManager) aclMutation(identity operations.RequestIdentity, operation string) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	f.lastIdentity, f.aclMutationCalls = identity, f.aclMutationCalls+1
	result := kafka.NewOperationResult(operation, []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "acl", Name: "orders"}, Status: kafka.OperationStatusSucceeded}})
	return storage.OperationRecord{ID: "acl-operation", Operation: operation, Status: storage.OperationSucceeded}, result, true, nil
}
func (f *fakeReassignmentManager) SubmitCreateACLs(_ context.Context, identity operations.RequestIdentity, _ kafka.CreateACLBatchRequest) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	return f.aclMutation(identity, operations.OperationACLCreate)
}
func (f *fakeReassignmentManager) SubmitDeleteACLs(_ context.Context, identity operations.RequestIdentity, _ kafka.DeleteACLRequest, _ []kafka.ACLBinding) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	return f.aclMutation(identity, operations.OperationACLDelete)
}
func (f *fakeReassignmentManager) scramMutation(identity operations.RequestIdentity, operation string) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	f.lastIdentity, f.scramMutationCalls = identity, f.scramMutationCalls+1
	result := kafka.NewOperationResult(operation, []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "scram_credential", Name: "app:SCRAM-SHA-512"}, Status: kafka.OperationStatusSucceeded}})
	return storage.OperationRecord{ID: "scram-operation", Operation: operation, Status: storage.OperationSucceeded}, result, true, nil
}
func (f *fakeReassignmentManager) SubmitUpsertSCRAM(_ context.Context, identity operations.RequestIdentity, _ kafka.UpsertSCRAMCredentialRequest) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	return f.scramMutation(identity, operations.OperationSCRAMUpsert)
}
func (f *fakeReassignmentManager) SubmitDeleteSCRAM(_ context.Context, identity operations.RequestIdentity, _ kafka.DeleteSCRAMCredentialRequest) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	return f.scramMutation(identity, operations.OperationSCRAMDelete)
}
func (f *fakeReassignmentManager) SubmitDeleteRecords(_ context.Context, identity operations.RequestIdentity, request kafka.DeleteRecordsRequest) (storage.OperationRecord, kafka.DeleteRecordsResult, bool, error) {
	f.lastIdentity, f.deleteRecordsCalls = identity, f.deleteRecordsCalls+1
	operation := kafka.NewOperationResult(operations.OperationDeleteRecords, []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "topic_partition_records", Topic: request.Topic, Partition: request.Partitions[0].Partition, HasPartition: true}, Status: kafka.OperationStatusSubmitted}})
	result := kafka.DeleteRecordsResult{Operation: operation, Topic: request.Topic, Partitions: []kafka.DeleteRecordsPartitionResult{{Partition: request.Partitions[0].Partition, BeforeOffset: request.Partitions[0].BeforeOffset}}}
	return storage.OperationRecord{ID: "delete-records-operation", Operation: operations.OperationDeleteRecords, Status: storage.OperationSubmitted}, result, true, nil
}
func (f *fakeReassignmentManager) SubmitProduceMessage(_ context.Context, identity operations.RequestIdentity, request kafka.ProduceMessageRequest) (storage.OperationRecord, kafka.ProduceMessageResult, bool, error) {
	f.lastIdentity, f.produceCalls = identity, f.produceCalls+1
	f.lastProduce = request
	result := kafka.ProduceMessageResult{Operation: kafka.NewOperationResult(operations.OperationMessageProduce, []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "topic", Name: request.Topic}, Status: kafka.OperationStatusSucceeded}}), Partition: 2, Offset: 42}
	return storage.OperationRecord{ID: "produce-operation", Operation: operations.OperationMessageProduce, Status: storage.OperationSucceeded}, result, true, nil
}
func (f *fakeReassignmentManager) SubmitProduceMessageBatch(_ context.Context, identity operations.RequestIdentity, request kafka.ProduceMessageBatchRequest) (storage.OperationRecord, kafka.ProduceMessageBatchResult, bool, error) {
	f.lastIdentity, f.produceBatchCalls = identity, f.produceBatchCalls+1
	f.lastProduceBatch = request
	result := kafka.ProduceMessageBatchResult{Operation: kafka.NewOperationResult(operations.OperationMessageProduceBatch, []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "message", Name: request.Messages[0].Topic}, Status: kafka.OperationStatusSucceeded}}), Messages: []kafka.ProduceMessageResult{{Partition: 1, Offset: 7}}}
	return storage.OperationRecord{ID: "produce-batch-operation", Operation: operations.OperationMessageProduceBatch, Status: storage.OperationSucceeded}, result, true, nil
}

func (f *fakeReassignmentManager) SubmitAlter(_ context.Context, identity operations.RequestIdentity, plan kafka.PartitionReassignmentPlan) (storage.OperationRecord, bool, error) {
	f.alterCalls++
	f.lastIdentity, f.lastPlan = identity, plan
	return testDurableOperation("alter-op", operations.OperationReassignmentAlter), true, nil
}

func (f *fakeReassignmentManager) SubmitCancel(_ context.Context, identity operations.RequestIdentity, request kafka.CancelPartitionReassignmentsRequest) (storage.OperationRecord, bool, error) {
	f.cancelCalls++
	f.lastIdentity, f.lastCancel = identity, request
	return testDurableOperation("cancel-op", operations.OperationReassignmentCancel), true, nil
}

func testDurableOperation(id, operation string) storage.OperationRecord {
	now := time.Now().UTC()
	return storage.OperationRecord{ID: id, PrincipalSource: "local-root", PrincipalID: "root", ClusterID: "local", ClusterName: "Local", Operation: operation, Status: storage.OperationSubmitted, TargetJSON: `{}`, ResultJSON: `{}`, CreatedAt: now, UpdatedAt: now}
}
