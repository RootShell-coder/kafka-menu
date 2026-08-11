package grpcapi

import (
	"context"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type fakeKafkaReader struct {
	info                         kafka.ClusterInfo
	topics                       []kafka.TopicSummary
	consumerGroups               []kafka.ConsumerGroupSummary
	consumerOffsets              []kafka.GroupOffsetSummary
	consumerBatchOffsets         map[string][]kafka.GroupOffsetSummary
	consumerBatchOffsetsErr      error
	lastConsumerBatchGroups      []string
	apiVersions                  []kafka.APIVersion
	features                     kafka.ClusterFeatureSnapshot
	featureLevels                kafka.ClusterFeatureLevels
	brokerStorage                kafka.BrokerLogDirectoryPage
	lastBrokerStorageRequest     kafka.ListBrokerLogDirectoriesRequest
	brokerConfigs                kafka.BrokerConfigPage
	lastBrokerConfigRequest      kafka.ListBrokerConfigsRequest
	alterBrokerConfigResult      kafka.OperationResult
	alterBrokerConfigErr         error
	lastAlterBrokerConfigRequest kafka.AlterBrokerConfigsRequest
	produceResult                kafka.ProduceMessageResult
	lastProduceRequest           kafka.ProduceMessageRequest
	produceBatchResult           kafka.ProduceMessageBatchResult
	lastProduceBatchRequest      kafka.ProduceMessageBatchRequest
	deleteRecordsResult          kafka.DeleteRecordsResult
	lastDeleteRecordsRequest     kafka.DeleteRecordsRequest
	topicOperationResult         kafka.OperationResult
	lastCreateTopicRequest       kafka.CreateTopicRequest
	lastDeleteTopicRequest       kafka.DeleteTopicRequest
	lastCreatePartitionsRequest  kafka.CreatePartitionsRequest
	lastAlterTopicConfigsRequest kafka.AlterTopicConfigsRequest
	quotaOperationResult         kafka.OperationResult
	clientQuotas                 []kafka.ClientQuota
	acls                         []kafka.ACLBinding
	scramCredentials             []kafka.SCRAMCredential
	lastAlterQuotaRequest        kafka.AlterClientQuotaRequest
	err                          error
	lastConfig                   kafka.ClusterConfig
}

func (f *fakeKafkaReader) ProduceMessage(_ context.Context, cfg kafka.ClusterConfig, request kafka.ProduceMessageRequest) (kafka.ProduceMessageResult, error) {
	f.lastConfig = cfg
	f.lastProduceRequest = request
	return f.produceResult, f.err
}

func (f *fakeKafkaReader) ProduceMessageBatch(_ context.Context, cfg kafka.ClusterConfig, request kafka.ProduceMessageBatchRequest) (kafka.ProduceMessageBatchResult, error) {
	f.lastConfig = cfg
	f.lastProduceBatchRequest = request
	return f.produceBatchResult, f.err
}

func (f *fakeKafkaReader) DeleteRecords(_ context.Context, cfg kafka.ClusterConfig, request kafka.DeleteRecordsRequest) (kafka.DeleteRecordsResult, error) {
	f.lastConfig = cfg
	f.lastDeleteRecordsRequest = request
	return f.deleteRecordsResult, f.err
}

func (f *fakeKafkaReader) CreateTopic(_ context.Context, cfg kafka.ClusterConfig, request kafka.CreateTopicRequest) (kafka.OperationResult, error) {
	f.lastConfig = cfg
	f.lastCreateTopicRequest = request
	return f.topicOperationResult, f.err
}

func (f *fakeKafkaReader) DeleteTopic(_ context.Context, cfg kafka.ClusterConfig, request kafka.DeleteTopicRequest) (kafka.OperationResult, error) {
	f.lastConfig = cfg
	f.lastDeleteTopicRequest = request
	return f.topicOperationResult, f.err
}

func (f *fakeKafkaReader) CreatePartitions(_ context.Context, cfg kafka.ClusterConfig, request kafka.CreatePartitionsRequest) (kafka.OperationResult, error) {
	f.lastConfig = cfg
	f.lastCreatePartitionsRequest = request
	return f.topicOperationResult, f.err
}

func (f *fakeKafkaReader) AlterTopicConfigs(_ context.Context, cfg kafka.ClusterConfig, request kafka.AlterTopicConfigsRequest) (kafka.OperationResult, error) {
	f.lastConfig = cfg
	f.lastAlterTopicConfigsRequest = request
	return f.topicOperationResult, f.err
}

func (f *fakeKafkaReader) AlterClientQuota(_ context.Context, cfg kafka.ClusterConfig, request kafka.AlterClientQuotaRequest) (kafka.OperationResult, error) {
	f.lastConfig = cfg
	f.lastAlterQuotaRequest = request
	return f.quotaOperationResult, f.err
}

func (f *fakeKafkaReader) ListClientQuotas(context.Context, kafka.ClusterConfig) ([]kafka.ClientQuota, error) {
	return append([]kafka.ClientQuota(nil), f.clientQuotas...), f.err
}
func (f *fakeKafkaReader) ListACLs(context.Context, kafka.ClusterConfig) ([]kafka.ACLBinding, error) {
	return append([]kafka.ACLBinding(nil), f.acls...), f.err
}
func (f *fakeKafkaReader) ListSCRAMCredentials(context.Context, kafka.ClusterConfig) ([]kafka.SCRAMCredential, error) {
	return append([]kafka.SCRAMCredential(nil), f.scramCredentials...), f.err
}

func (f *fakeKafkaReader) ListBrokerLogDirectories(_ context.Context, cfg kafka.ClusterConfig, request kafka.ListBrokerLogDirectoriesRequest) (kafka.BrokerLogDirectoryPage, error) {
	f.lastConfig = cfg
	f.lastBrokerStorageRequest = request
	if f.err != nil {
		return kafka.BrokerLogDirectoryPage{}, f.err
	}
	return f.brokerStorage, nil
}
func (f *fakeKafkaReader) ListBrokerConfigPage(_ context.Context, cfg kafka.ClusterConfig, request kafka.ListBrokerConfigsRequest) (kafka.BrokerConfigPage, error) {
	f.lastConfig = cfg
	f.lastBrokerConfigRequest = request
	if f.err != nil {
		return kafka.BrokerConfigPage{}, f.err
	}
	return f.brokerConfigs, nil
}

func (f *fakeKafkaReader) AlterBrokerConfigs(_ context.Context, cfg kafka.ClusterConfig, request kafka.AlterBrokerConfigsRequest) (kafka.OperationResult, error) {
	f.lastConfig = cfg
	f.lastAlterBrokerConfigRequest = request
	return f.alterBrokerConfigResult, f.alterBrokerConfigErr
}

func (f *fakeKafkaReader) ListAPIVersions(_ context.Context, cfg kafka.ClusterConfig) ([]kafka.APIVersion, error) {
	f.lastConfig = cfg
	if f.err != nil {
		return nil, f.err
	}
	return f.apiVersions, nil
}

func (f *fakeKafkaReader) GetClusterFeatureSnapshot(_ context.Context, cfg kafka.ClusterConfig) (kafka.ClusterFeatureSnapshot, error) {
	f.lastConfig = cfg
	if f.err != nil {
		return kafka.ClusterFeatureSnapshot{}, f.err
	}
	return f.features, nil
}

func (f *fakeKafkaReader) ListClusterFeatureLevels(context.Context, kafka.ClusterConfig) (kafka.ClusterFeatureLevels, error) {
	return f.featureLevels, f.err
}

func (f *fakeKafkaReader) TestConnection(_ context.Context, cfg kafka.ClusterConfig) (kafka.ClusterInfo, error) {
	f.lastConfig = cfg
	if f.err != nil {
		return kafka.ClusterInfo{}, f.err
	}
	return f.info, nil
}

func (f *fakeKafkaReader) ListTopics(_ context.Context, cfg kafka.ClusterConfig) ([]kafka.TopicSummary, error) {
	f.lastConfig = cfg
	if f.err != nil {
		return nil, f.err
	}
	return f.topics, nil
}

func (f *fakeKafkaReader) DescribeConsumerGroup(_ context.Context, _ kafka.ClusterConfig, group string) (kafka.ConsumerGroupDetail, error) {
	return kafka.ConsumerGroupDetail{ConsumerGroupSummary: kafka.ConsumerGroupSummary{GroupID: group}}, f.err
}

func (f *fakeKafkaReader) ListConsumerGroups(context.Context, kafka.ClusterConfig) ([]kafka.ConsumerGroupSummary, error) {
	return append([]kafka.ConsumerGroupSummary(nil), f.consumerGroups...), f.err
}
func (f *fakeKafkaReader) ListConsumerGroupOffsetsBatch(_ context.Context, _ kafka.ClusterConfig, groups []string) (map[string][]kafka.GroupOffsetSummary, error) {
	f.lastConsumerBatchGroups = append([]string(nil), groups...)
	if f.consumerBatchOffsetsErr != nil {
		return nil, f.consumerBatchOffsetsErr
	}
	return f.consumerBatchOffsets, nil
}
func (f *fakeKafkaReader) ListConsumerGroupOffsets(context.Context, kafka.ClusterConfig, string) ([]kafka.GroupOffsetSummary, error) {
	return append([]kafka.GroupOffsetSummary(nil), f.consumerOffsets...), f.err
}

type fakeClusterStore struct {
	clusters []storage.Cluster
	err      error
}

func (f fakeClusterStore) ListClusters(context.Context) ([]storage.Cluster, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.clusters, nil
}

func (f fakeClusterStore) GetCluster(_ context.Context, id string) (storage.Cluster, error) {
	if f.err != nil {
		return storage.Cluster{}, f.err
	}
	for _, cluster := range f.clusters {
		if cluster.ID == id {
			return cluster, nil
		}
	}
	return storage.Cluster{}, storage.ErrNotFound
}

type fakeAuditStore struct {
	events    []storage.AuditEvent
	err       error
	lastLimit int
}

type fakeSessionClusterMutationStore struct {
	clusters          map[string]storage.Cluster
	selectedBySession map[string]string
	events            []storage.AuditEvent
	err               error
}

func (f *fakeSessionClusterMutationStore) SelectSessionClusterWithAudit(_ context.Context, sessionID, id string, event storage.AuditEvent) error {
	if f.err != nil {
		return f.err
	}
	cluster, ok := f.clusters[id]
	if !ok {
		return storage.ErrNotFound
	}
	if !cluster.Enabled {
		return storage.ErrClusterDisabled
	}
	f.selectedBySession[sessionID] = id
	f.events = append(f.events, event)
	return nil
}

type fakeClusterSelectionAuthorizer struct {
	sessionID string
	event     storage.AuditEvent
	err       error
}

func (f fakeClusterSelectionAuthorizer) AuthorizeClusterSelection(_ context.Context, _ storage.Cluster) (string, storage.AuditEvent, error) {
	return f.sessionID, f.event, f.err
}

func (f *fakeAuditStore) ListAuditEvents(_ context.Context, limit int) ([]storage.AuditEvent, error) {
	f.lastLimit = limit
	if f.err != nil {
		return nil, f.err
	}
	return f.events, nil
}
