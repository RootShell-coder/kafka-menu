package kafka

import (
	"context"
	"errors"
)

type fakeFactory struct {
	admin       AdminClient
	producer    ProducerClient
	reader      MessageReaderClient
	err         error
	probeErrors map[string]error
}

func (f fakeFactory) NewAdmin(ClusterConfig) (AdminClient, error) {
	if f.err != nil {
		return nil, f.err
	}
	if f.admin == nil {
		return nil, errors.New("fake kafka admin is not configured")
	}
	return f.admin, nil
}

func (f fakeFactory) ProbeBroker(_ ClusterConfig, address string) error {
	return f.probeErrors[address]
}

func (f fakeFactory) NewProducer(ClusterConfig, bool) (ProducerClient, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.producer, nil
}

func (f fakeFactory) NewMessageReader(ClusterConfig) (MessageReaderClient, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.reader, nil
}

type fakeAdmin struct {
	brokers                             []Broker
	controllerID                        int32
	apiVersions                         []APIVersion
	featureLevels                       ClusterFeatureLevels
	featureUpdates                      []ClusterFeatureUpdate
	featureUpdateResults                []ClusterFeatureUpdateResult
	featureUpdateErr                    error
	listAPIVersionsCalls                int
	acls                                []ACLBinding
	clientQuotas                        []ClientQuota
	alterClientQuotaRequest             AlterClientQuotaRequest
	alterClientQuotaCalled              bool
	scramCredentials                    []SCRAMCredential
	scramCredentialsErr                 error
	listSCRAMCredentialsCalls           int
	upsertSCRAMRequest                  UpsertSCRAMCredentialRequest
	deleteSCRAMRequest                  DeleteSCRAMCredentialRequest
	partitionReassignments              []PartitionReassignment
	alterPartitionReassignmentsRequest  AlterPartitionReassignmentsRequest
	alterPartitionReassignmentsCalled   bool
	cancelPartitionReassignmentsRequest CancelPartitionReassignmentsRequest
	cancelPartitionReassignmentsCalled  bool
	brokerConfigs                       []BrokerConfig
	brokerLogDirectories                []BrokerLogDirectoryReplica
	describeBrokerLogDirectoryIDs       []int32
	describeBrokerLogDirectoryCalls     int
	describeBrokerLogDirectoryErr       error
	alterBrokerConfigRequests           []AlterBrokerConfigsRequest
	alterBrokerConfigErrors             map[int32]error
	electPreferredLeadersRequest        ElectPreferredLeadersRequest
	electUncleanLeadersRequest          ElectUncleanLeadersRequest
	topics                              []TopicSummary
	topicDetails                        []TopicDetail
	groups                              []ConsumerGroupSummary
	groupDetail                         ConsumerGroupDetail
	offsets                             []GroupOffsetSummary
	batchOffsets                        map[string][]GroupOffsetSummary
	batchOffsetsErr                     error
	deleteConsumerGroupOffsetRequest    DeleteConsumerGroupOffsetRequest
	deleteConsumerGroupOffsetCalled     bool
	deleteConsumerGroupRequest          DeleteConsumerGroupRequest
	removeConsumerMembersRequest        RemoveConsumerGroupMembersRequest
	offsetLookupResults                 map[string]map[int32]OffsetLookupResult
	closed                              bool
	createTopicRequest                  CreateTopicRequest
	createTopicBlock                    <-chan struct{}
	createACLRequest                    CreateACLRequest
	createACLCalled                     bool
	createACLBatchRequest               CreateACLBatchRequest
	createACLBatchCalled                bool
	deleteACLRequest                    DeleteACLRequest
	deleteACLResult                     DeleteACLResult
	deleteACLCalled                     bool
	createPartitionsRequest             CreatePartitionsRequest
	deleteTopicRequest                  DeleteTopicRequest
	alterTopicConfigsRequest            AlterTopicConfigsRequest
	deleteRecordsRequest                DeleteRecordsRequest
	deleteRecordsCalled                 bool
	alterConsumerGroupOffsets           []ConsumerGroupOffsetReset
	alterConsumerGroupOffsetsCalled     bool
}

func (f *fakeAdmin) DescribeCluster() ([]Broker, int32, error) {
	controllerID := f.controllerID
	if controllerID == 0 {
		controllerID = 1
	}
	return f.brokers, controllerID, nil
}

func (f *fakeAdmin) ListAPIVersions() ([]APIVersion, error) {
	f.listAPIVersionsCalls++
	if f.apiVersions == nil {
		versions := make([]APIVersion, 0, len(operatorFeatureRequirements))
		for _, requirement := range operatorFeatureRequirements {
			versions = append(versions, APIVersion{BrokerID: 1, APIKey: requirement.APIKey, APIName: requirement.APIName, MinVersion: 0, MaxVersion: requirement.MinimumAPIVersion})
		}
		return versions, nil
	}
	return f.apiVersions, nil
}

func (f *fakeAdmin) ListClusterFeatureLevels() (ClusterFeatureLevels, error) {
	return f.featureLevels, nil
}
func (f *fakeAdmin) UpdateClusterFeatures(updates []ClusterFeatureUpdate) ([]ClusterFeatureUpdateResult, error) {
	f.featureUpdates = append([]ClusterFeatureUpdate(nil), updates...)
	return f.featureUpdateResults, f.featureUpdateErr
}

func (f *fakeAdmin) ListACLs() ([]ACLBinding, error) {
	return f.acls, nil
}

func (f *fakeAdmin) CreateACL(request CreateACLRequest) error {
	f.createACLRequest = request
	f.createACLCalled = true
	return nil
}

func (f *fakeAdmin) CreateACLBatch(request CreateACLBatchRequest) error {
	f.createACLBatchRequest = request
	f.createACLBatchCalled = true
	return nil
}

func (f *fakeAdmin) DeleteACL(request DeleteACLRequest) (DeleteACLResult, error) {
	f.deleteACLRequest = request
	f.deleteACLCalled = true
	return f.deleteACLResult, nil
}

func (f *fakeAdmin) ListClientQuotas() ([]ClientQuota, error) {
	return f.clientQuotas, nil
}

func (f *fakeAdmin) AlterClientQuota(request AlterClientQuotaRequest) error {
	f.alterClientQuotaRequest = request
	f.alterClientQuotaCalled = true
	return nil
}

func (f *fakeAdmin) ListSCRAMCredentials() ([]SCRAMCredential, error) {
	f.listSCRAMCredentialsCalls++
	return f.scramCredentials, f.scramCredentialsErr
}

func (f *fakeAdmin) UpsertSCRAMCredential(request UpsertSCRAMCredentialRequest) error {
	f.upsertSCRAMRequest = request
	return nil
}

func (f *fakeAdmin) DeleteSCRAMCredential(request DeleteSCRAMCredentialRequest) error {
	f.deleteSCRAMRequest = request
	return nil
}

func (f *fakeAdmin) ListPartitionReassignments() ([]PartitionReassignment, error) {
	return f.partitionReassignments, nil
}

func (f *fakeAdmin) AlterPartitionReassignments(request AlterPartitionReassignmentsRequest) error {
	f.alterPartitionReassignmentsRequest = request
	f.alterPartitionReassignmentsCalled = true
	return nil
}

func (f *fakeAdmin) CancelPartitionReassignments(request CancelPartitionReassignmentsRequest) error {
	f.cancelPartitionReassignmentsRequest = request
	f.cancelPartitionReassignmentsCalled = true
	return nil
}

func (f *fakeAdmin) ListBrokerConfigs() ([]BrokerConfig, error) {
	return f.brokerConfigs, nil
}

func (f *fakeAdmin) DescribeBrokerLogDirectories(ids []int32) ([]BrokerLogDirectoryReplica, error) {
	f.describeBrokerLogDirectoryCalls++
	f.describeBrokerLogDirectoryIDs = append([]int32(nil), ids...)
	return f.brokerLogDirectories, f.describeBrokerLogDirectoryErr
}

func (f *fakeAdmin) AlterBrokerConfig(brokerID int32, set map[string]string, deleteKeys []string, validateOnly bool) error {
	f.alterBrokerConfigRequests = append(f.alterBrokerConfigRequests, AlterBrokerConfigsRequest{
		BrokerIDs: []int32{brokerID}, Set: set, Delete: deleteKeys, ValidateOnly: validateOnly,
	})
	return f.alterBrokerConfigErrors[brokerID]
}

func (f *fakeAdmin) ElectPreferredLeaders(request ElectPreferredLeadersRequest) error {
	f.electPreferredLeadersRequest = request
	return nil
}

func (f *fakeAdmin) ElectUncleanLeaders(request ElectUncleanLeadersRequest) error {
	f.electUncleanLeadersRequest = request
	return nil
}

func (f *fakeAdmin) ListTopics() ([]TopicSummary, error) {
	return f.topics, nil
}

func (f *fakeAdmin) DescribeTopics([]string) ([]TopicDetail, error) {
	return f.topicDetails, nil
}

func (f *fakeAdmin) ListConsumerGroups() ([]ConsumerGroupSummary, error) {
	return f.groups, nil
}

func (f *fakeAdmin) DescribeConsumerGroup(string) (ConsumerGroupDetail, error) {
	return f.groupDetail, nil
}

func (f *fakeAdmin) ListConsumerGroupOffsets(string) ([]GroupOffsetSummary, error) {
	return f.offsets, nil
}

func (f *fakeAdmin) ListConsumerGroupOffsetsBatch([]string) (map[string][]GroupOffsetSummary, error) {
	return f.batchOffsets, f.batchOffsetsErr
}

func (f *fakeAdmin) DeleteConsumerGroupOffset(request DeleteConsumerGroupOffsetRequest) error {
	f.deleteConsumerGroupOffsetRequest = request
	f.deleteConsumerGroupOffsetCalled = true
	return nil
}

func (f *fakeAdmin) DeleteConsumerGroup(request DeleteConsumerGroupRequest) error {
	f.deleteConsumerGroupRequest = request
	return nil
}

func (f *fakeAdmin) RemoveConsumerGroupMembers(request RemoveConsumerGroupMembersRequest) error {
	f.removeConsumerMembersRequest = request
	return nil
}

func (f *fakeAdmin) ListOffsets(partitions map[string]map[int32]int64) (map[string]map[int32]OffsetLookupResult, error) {
	if f.offsetLookupResults != nil {
		return f.offsetLookupResults, nil
	}
	result := make(map[string]map[int32]OffsetLookupResult, len(partitions))
	for topic, topicPartitions := range partitions {
		result[topic] = make(map[int32]OffsetLookupResult, len(topicPartitions))
		for partition := range topicPartitions {
			result[topic][partition] = OffsetLookupResult{Offset: 42, LeaderEpoch: -1}
		}
	}
	return result, nil
}

func (f *fakeAdmin) CreateTopic(request CreateTopicRequest) error {
	f.createTopicRequest = request
	if f.createTopicBlock != nil {
		<-f.createTopicBlock
	}
	return nil
}

func (f *fakeAdmin) CreatePartitions(request CreatePartitionsRequest) error {
	f.createPartitionsRequest = request
	return nil
}

func (f *fakeAdmin) DeleteTopic(request DeleteTopicRequest) error {
	f.deleteTopicRequest = request
	return nil
}

func (f *fakeAdmin) AlterTopicConfigs(request AlterTopicConfigsRequest) error {
	f.alterTopicConfigsRequest = request
	return nil
}

func (f *fakeAdmin) DeleteRecords(request DeleteRecordsRequest) error {
	f.deleteRecordsRequest = request
	f.deleteRecordsCalled = true
	return nil
}

func (f *fakeAdmin) AlterConsumerGroupOffsets(_ string, offsets []ConsumerGroupOffsetReset) error {
	f.alterConsumerGroupOffsetsCalled = true
	f.alterConsumerGroupOffsets = offsets
	return nil
}

func (f *fakeAdmin) Close() error {
	f.closed = true
	return nil
}

type fakeProducer struct {
	request  ProduceMessageRequest
	result   ProduceMessageResult
	requests []ProduceMessageRequest
	results  []ProduceMessageResult
	errors   []error
	closed   bool
}

func (f *fakeProducer) SendMessage(request ProduceMessageRequest) (ProduceMessageResult, error) {
	f.request = request
	f.requests = append(f.requests, request)
	if len(f.results) >= len(f.requests) {
		index := len(f.requests) - 1
		var err error
		if len(f.errors) > index {
			err = f.errors[index]
		}
		return f.results[index], err
	}
	return f.result, nil
}

func (f *fakeProducer) Close() error {
	f.closed = true
	return nil
}

type fakeReader struct {
	request  ReadMessagesRequest
	messages []MessageRecord
	closed   bool
}

func (f *fakeReader) ReadMessages(_ context.Context, request ReadMessagesRequest) ([]MessageRecord, error) {
	f.request = request
	return f.messages, nil
}

func (f *fakeReader) Close() error {
	f.closed = true
	return nil
}
