package httpapi

import (
	"context"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/identity"
	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/ksqldb"
	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

var testOIDCSource = identity.OIDCPrincipalSource("http://issuer.test")

type fakeKafkaMetadataReader struct {
	info                         kafka.ClusterInfo
	brokers                      []kafka.Broker
	controllerID                 int32
	topics                       []kafka.TopicSummary
	topicDetails                 []kafka.TopicDetail
	groups                       []kafka.ConsumerGroupSummary
	groupDetail                  kafka.ConsumerGroupDetail
	offsets                      []kafka.GroupOffsetSummary
	batchOffsets                 map[string][]kafka.GroupOffsetSummary
	batchOffsetsErr              error
	lastBatchGroups              []string
	offsetResetResult            kafka.ResetConsumerGroupOffsetsResult
	messages                     []kafka.MessageRecord
	acls                         []kafka.ACLBinding
	quotas                       []kafka.ClientQuota
	scramCredentials             []kafka.SCRAMCredential
	reassignments                []kafka.PartitionReassignment
	reassignmentPlan             kafka.PartitionReassignmentPlan
	reassignmentPlanErr          error
	apiVersions                  []kafka.APIVersion
	featureSnapshot              kafka.ClusterFeatureSnapshot
	featureLevels                kafka.ClusterFeatureLevels
	clusterFeaturePlan           kafka.ClusterFeatureUpdatePlan
	brokerStoragePage            kafka.BrokerLogDirectoryPage
	brokerReplicaMetrics         []kafka.BrokerReplicaMetrics
	brokerReplicaMetricsErr      error
	lastBrokerStorageRequest     kafka.ListBrokerLogDirectoriesRequest
	brokerConfigPage             kafka.BrokerConfigPage
	lastBrokerConfigRequest      kafka.ListBrokerConfigsRequest
	alterBrokerConfigResult      kafka.OperationResult
	alterBrokerConfigErr         error
	lastAlterBrokerConfigRequest kafka.AlterBrokerConfigsRequest
	err                          error
	brokersErr                   error
	topicsErr                    error
	topicsWait                   bool
	topicDetailsErr              error
	groupsErr                    error
	offsetsErr                   error
	messagesErr                  error
	aclsErr                      error
	quotasErr                    error
	scramErr                     error
	reassignmentsErr             error
	testConnectionCalls          int
	lastTestConfig               kafka.ClusterConfig
	lastCandidateSecret          kafka.ClusterSecret
	listBrokersCalls             int
	probeBrokersCalls            int
	listTopicsCalls              int
	describeTopicsCalls          int
	listGroupsCalls              int
	listOffsetsCalls             int
	readMessagesCalls            int
	listACLsCalls                int
	listQuotasCalls              int
	listSCRAMCalls               int
	listReassignCalls            int
	lastTopicNames               []string
	lastGroupID                  string
	lastReadRequest              kafka.ReadMessagesRequest
	produceResult                kafka.ProduceMessageResult
	produceErr                   error
	lastProduceRequest           kafka.ProduceMessageRequest
	produceBatchResult           kafka.ProduceMessageBatchResult
	produceBatchErr              error
	lastProduceBatchRequest      kafka.ProduceMessageBatchRequest
	deleteRecordsResult          kafka.DeleteRecordsResult
	deleteRecordsErr             error
	lastDeleteRecordsRequest     kafka.DeleteRecordsRequest
	deleteRecordsCalls           int
	topicOperationResult         kafka.OperationResult
	topicOperationErr            error
	lastCreateTopicRequest       kafka.CreateTopicRequest
	lastDeleteTopicRequest       kafka.DeleteTopicRequest
	lastCreatePartitionsRequest  kafka.CreatePartitionsRequest
	lastAlterTopicConfigsRequest kafka.AlterTopicConfigsRequest
	aclOperationResult           kafka.OperationResult
	aclOperationErr              error
	lastCreateACLBatchRequest    kafka.CreateACLBatchRequest
	deleteACLResult              kafka.DeleteACLResult
	deleteACLApplyResult         kafka.DeleteACLResult
	deleteACLErr                 error
	lastDeleteACLRequest         kafka.DeleteACLRequest
	quotaOperationResult         kafka.OperationResult
	quotaOperationErr            error
	lastAlterQuotaRequest        kafka.AlterClientQuotaRequest
	scramOperationResult         kafka.OperationResult
	scramOperationErr            error
	lastUpsertSCRAMRequest       kafka.UpsertSCRAMCredentialRequest
	lastDeleteSCRAMRequest       kafka.DeleteSCRAMCredentialRequest
}

func (f *fakeKafkaMetadataReader) ListBrokerReplicaMetrics(context.Context, kafka.ClusterConfig, []int32) ([]kafka.BrokerReplicaMetrics, error) {
	return append([]kafka.BrokerReplicaMetrics(nil), f.brokerReplicaMetrics...), f.brokerReplicaMetricsErr
}

func (f *fakeKafkaMetadataReader) ListAPIVersions(context.Context, kafka.ClusterConfig) ([]kafka.APIVersion, error) {
	return f.apiVersions, nil
}
func (f *fakeKafkaMetadataReader) GetClusterFeatureSnapshot(context.Context, kafka.ClusterConfig) (kafka.ClusterFeatureSnapshot, error) {
	return f.featureSnapshot, nil
}

func (f *fakeKafkaMetadataReader) ListClusterFeatureLevels(context.Context, kafka.ClusterConfig) (kafka.ClusterFeatureLevels, error) {
	return f.featureLevels, nil
}
func (f *fakeKafkaMetadataReader) PlanClusterFeatureUpdates(context.Context, kafka.ClusterConfig, []kafka.ClusterFeatureUpdate) (kafka.ClusterFeatureUpdatePlan, error) {
	return f.clusterFeaturePlan, f.err
}
func (f *fakeKafkaMetadataReader) ListBrokerLogDirectories(_ context.Context, _ kafka.ClusterConfig, request kafka.ListBrokerLogDirectoriesRequest) (kafka.BrokerLogDirectoryPage, error) {
	f.lastBrokerStorageRequest = request
	return f.brokerStoragePage, nil
}
func (f *fakeKafkaMetadataReader) ListBrokerConfigPage(_ context.Context, _ kafka.ClusterConfig, request kafka.ListBrokerConfigsRequest) (kafka.BrokerConfigPage, error) {
	f.lastBrokerConfigRequest = request
	return f.brokerConfigPage, nil
}

func (f *fakeKafkaMetadataReader) AlterBrokerConfigs(_ context.Context, _ kafka.ClusterConfig, request kafka.AlterBrokerConfigsRequest) (kafka.OperationResult, error) {
	f.lastAlterBrokerConfigRequest = request
	return f.alterBrokerConfigResult, f.alterBrokerConfigErr
}

func (f *fakeKafkaMetadataReader) TestConnection(_ context.Context, config kafka.ClusterConfig) (kafka.ClusterInfo, error) {
	f.lastTestConfig = config
	f.testConnectionCalls++
	if f.err != nil {
		return kafka.ClusterInfo{}, f.err
	}
	return f.info, nil
}

func (f *fakeKafkaMetadataReader) TestConnectionWithSecret(_ context.Context, config kafka.ClusterConfig, secret kafka.ClusterSecret) (kafka.ClusterInfo, error) {
	f.lastCandidateSecret = secret
	return f.TestConnection(context.Background(), config)
}

func (f *fakeKafkaMetadataReader) ListBrokers(context.Context, kafka.ClusterConfig) ([]kafka.Broker, int32, error) {
	f.listBrokersCalls++
	if f.brokersErr != nil {
		return f.brokers, f.controllerID, f.brokersErr
	}
	return f.brokers, f.controllerID, nil
}

func (f *fakeKafkaMetadataReader) ProbeBrokers(_ context.Context, _ kafka.ClusterConfig, brokers []kafka.Broker) []kafka.Broker {
	f.probeBrokersCalls++
	return append([]kafka.Broker(nil), brokers...)
}

func (f *fakeKafkaMetadataReader) ListTopics(ctx context.Context, _ kafka.ClusterConfig) ([]kafka.TopicSummary, error) {
	f.listTopicsCalls++
	if f.topicsWait {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if f.topicsErr != nil {
		return nil, f.topicsErr
	}
	if f.topics != nil {
		return f.topics, nil
	}
	return f.info.Topics, nil
}

func (f *fakeKafkaMetadataReader) DescribeTopics(_ context.Context, _ kafka.ClusterConfig, names []string) ([]kafka.TopicDetail, error) {
	f.describeTopicsCalls++
	f.lastTopicNames = append([]string(nil), names...)
	if f.topicDetailsErr != nil {
		return nil, f.topicDetailsErr
	}
	return f.topicDetails, nil
}

func (f *fakeKafkaMetadataReader) ListConsumerGroups(context.Context, kafka.ClusterConfig) ([]kafka.ConsumerGroupSummary, error) {
	f.listGroupsCalls++
	if f.groupsErr != nil {
		return nil, f.groupsErr
	}
	return f.groups, nil
}

func (f *fakeKafkaMetadataReader) DescribeConsumerGroup(_ context.Context, _ kafka.ClusterConfig, group string) (kafka.ConsumerGroupDetail, error) {
	f.lastGroupID = group
	if f.groupsErr != nil {
		return kafka.ConsumerGroupDetail{}, f.groupsErr
	}
	if f.groupDetail.GroupID != "" {
		return f.groupDetail, nil
	}
	return kafka.ConsumerGroupDetail{ConsumerGroupSummary: kafka.ConsumerGroupSummary{GroupID: group}}, nil
}

func (f *fakeKafkaMetadataReader) ListConsumerGroupOffsets(_ context.Context, _ kafka.ClusterConfig, group string) ([]kafka.GroupOffsetSummary, error) {
	f.listOffsetsCalls++
	f.lastGroupID = group
	if f.offsetsErr != nil {
		return nil, f.offsetsErr
	}
	return f.offsets, nil
}
func (f *fakeKafkaMetadataReader) ListConsumerGroupOffsetsBatch(_ context.Context, _ kafka.ClusterConfig, groups []string) (map[string][]kafka.GroupOffsetSummary, error) {
	f.lastBatchGroups = append([]string(nil), groups...)
	if f.batchOffsetsErr != nil {
		return nil, f.batchOffsetsErr
	}
	return f.batchOffsets, nil
}
func (f *fakeKafkaMetadataReader) ResetConsumerGroupOffsets(context.Context, kafka.ClusterConfig, kafka.ResetConsumerGroupOffsetsRequest) (kafka.ResetConsumerGroupOffsetsResult, error) {
	return f.offsetResetResult, f.offsetsErr
}

func (f *fakeKafkaMetadataReader) ReadMessages(_ context.Context, _ kafka.ClusterConfig, request kafka.ReadMessagesRequest) ([]kafka.MessageRecord, error) {
	f.readMessagesCalls++
	f.lastReadRequest = request
	if f.messagesErr != nil {
		return nil, f.messagesErr
	}
	return f.messages, nil
}

func (f *fakeKafkaMetadataReader) ProduceMessage(_ context.Context, _ kafka.ClusterConfig, request kafka.ProduceMessageRequest) (kafka.ProduceMessageResult, error) {
	f.lastProduceRequest = request
	return f.produceResult, f.produceErr
}

func (f *fakeKafkaMetadataReader) ProduceMessageBatch(_ context.Context, _ kafka.ClusterConfig, request kafka.ProduceMessageBatchRequest) (kafka.ProduceMessageBatchResult, error) {
	f.lastProduceBatchRequest = request
	return f.produceBatchResult, f.produceBatchErr
}

func (f *fakeKafkaMetadataReader) DeleteRecords(_ context.Context, _ kafka.ClusterConfig, request kafka.DeleteRecordsRequest) (kafka.DeleteRecordsResult, error) {
	f.deleteRecordsCalls++
	f.lastDeleteRecordsRequest = request
	return f.deleteRecordsResult, f.deleteRecordsErr
}

func (f *fakeKafkaMetadataReader) CreateTopic(_ context.Context, _ kafka.ClusterConfig, request kafka.CreateTopicRequest) (kafka.OperationResult, error) {
	f.lastCreateTopicRequest = request
	return f.topicOperationResult, f.topicOperationErr
}

func (f *fakeKafkaMetadataReader) DeleteTopic(_ context.Context, _ kafka.ClusterConfig, request kafka.DeleteTopicRequest) (kafka.OperationResult, error) {
	f.lastDeleteTopicRequest = request
	return f.topicOperationResult, f.topicOperationErr
}

func (f *fakeKafkaMetadataReader) CreatePartitions(_ context.Context, _ kafka.ClusterConfig, request kafka.CreatePartitionsRequest) (kafka.OperationResult, error) {
	f.lastCreatePartitionsRequest = request
	return f.topicOperationResult, f.topicOperationErr
}

func (f *fakeKafkaMetadataReader) AlterTopicConfigs(_ context.Context, _ kafka.ClusterConfig, request kafka.AlterTopicConfigsRequest) (kafka.OperationResult, error) {
	f.lastAlterTopicConfigsRequest = request
	return f.topicOperationResult, f.topicOperationErr
}

func (f *fakeKafkaMetadataReader) CreateACLBatch(_ context.Context, _ kafka.ClusterConfig, request kafka.CreateACLBatchRequest) (kafka.OperationResult, error) {
	f.lastCreateACLBatchRequest = request
	return f.aclOperationResult, f.aclOperationErr
}

func (f *fakeKafkaMetadataReader) DeleteACL(_ context.Context, _ kafka.ClusterConfig, request kafka.DeleteACLRequest) (kafka.DeleteACLResult, error) {
	f.lastDeleteACLRequest = request
	if !request.ValidateOnly && f.deleteACLApplyResult.Operation.Operation != "" {
		return f.deleteACLApplyResult, f.deleteACLErr
	}
	return f.deleteACLResult, f.deleteACLErr
}

func (f *fakeKafkaMetadataReader) AlterClientQuota(_ context.Context, _ kafka.ClusterConfig, request kafka.AlterClientQuotaRequest) (kafka.OperationResult, error) {
	f.lastAlterQuotaRequest = request
	return f.quotaOperationResult, f.quotaOperationErr
}

func (f *fakeKafkaMetadataReader) UpsertSCRAMCredential(_ context.Context, _ kafka.ClusterConfig, request kafka.UpsertSCRAMCredentialRequest) (kafka.OperationResult, error) {
	request.Password = append([]byte(nil), request.Password...)
	f.lastUpsertSCRAMRequest = request
	return f.scramOperationResult, f.scramOperationErr
}

func (f *fakeKafkaMetadataReader) DeleteSCRAMCredential(_ context.Context, _ kafka.ClusterConfig, request kafka.DeleteSCRAMCredentialRequest) (kafka.OperationResult, error) {
	f.lastDeleteSCRAMRequest = request
	return f.scramOperationResult, f.scramOperationErr
}

func (f *fakeKafkaMetadataReader) ListACLs(context.Context, kafka.ClusterConfig) ([]kafka.ACLBinding, error) {
	f.listACLsCalls++
	if f.aclsErr != nil {
		return nil, f.aclsErr
	}
	return f.acls, nil
}

func (f *fakeKafkaMetadataReader) ListClientQuotas(context.Context, kafka.ClusterConfig) ([]kafka.ClientQuota, error) {
	f.listQuotasCalls++
	if f.quotasErr != nil {
		return nil, f.quotasErr
	}
	return f.quotas, nil
}

func (f *fakeKafkaMetadataReader) ListSCRAMCredentials(context.Context, kafka.ClusterConfig) ([]kafka.SCRAMCredential, error) {
	f.listSCRAMCalls++
	if f.scramErr != nil {
		return nil, f.scramErr
	}
	return f.scramCredentials, nil
}

func (f *fakeKafkaMetadataReader) ListPartitionReassignments(context.Context, kafka.ClusterConfig) ([]kafka.PartitionReassignment, error) {
	f.listReassignCalls++
	if f.reassignmentsErr != nil {
		return nil, f.reassignmentsErr
	}
	return f.reassignments, nil
}

func (f *fakeKafkaMetadataReader) PlanPartitionReassignment(_ context.Context, _ kafka.ClusterConfig, request kafka.PartitionReassignmentRequest) (kafka.PartitionReassignmentPlan, error) {
	if f.reassignmentPlan.Topic == "" {
		return kafka.BuildPartitionReassignmentPlan(request, nil)
	}
	return f.reassignmentPlan, f.reassignmentPlanErr
}

type fakeClusterStore struct {
	clusters            map[string]storage.Cluster
	listErr             error
	getErr              error
	upsertErr           error
	deleteErr           error
	exportErr           error
	importErr           error
	lastUpsert          storage.Cluster
	deletedID           string
	imported            []storage.ClusterExport
	exportClusters      []storage.ClusterExport
	auditEvents         []storage.AuditEvent
	auditErr            error
	tlsMaterials        storage.ClusterTLSMaterials
	kafkaSecrets        map[string]storage.KafkaSecret
	lastCredentials     *storage.KafkaSecret
	capabilitySnapshots map[string]storage.ClusterCapabilitySnapshot
}

func newFakeClusterStore(clusters ...storage.Cluster) *fakeClusterStore {
	store := &fakeClusterStore{clusters: map[string]storage.Cluster{}, kafkaSecrets: map[string]storage.KafkaSecret{}, capabilitySnapshots: map[string]storage.ClusterCapabilitySnapshot{}}
	for _, cluster := range clusters {
		if cluster.KafkaVersion == "" {
			cluster.KafkaVersion = "4.0.0"
		}
		store.clusters[cluster.ID] = cluster
	}
	return store
}

func (f *fakeClusterStore) GetClusterCapabilitySnapshot(_ context.Context, clusterID string) (storage.ClusterCapabilitySnapshot, error) {
	snapshot, ok := f.capabilitySnapshots[clusterID]
	if !ok {
		return storage.ClusterCapabilitySnapshot{}, storage.ErrNotFound
	}
	return snapshot, nil
}

func (f *fakeClusterStore) ListClusters(context.Context) ([]storage.Cluster, error) {
	if f.listErr != nil {
		return nil, f.listErr
	}
	clusters := make([]storage.Cluster, 0, len(f.clusters))
	for _, cluster := range f.clusters {
		clusters = append(clusters, cluster)
	}
	return clusters, nil
}

func (f *fakeClusterStore) GetCluster(_ context.Context, id string) (storage.Cluster, error) {
	if f.getErr != nil {
		return storage.Cluster{}, f.getErr
	}
	cluster, ok := f.clusters[id]
	if !ok {
		return storage.Cluster{}, storage.ErrNotFound
	}
	return cluster, nil
}

func (f *fakeClusterStore) UpsertCluster(_ context.Context, cluster storage.Cluster) error {
	if f.upsertErr != nil {
		return f.upsertErr
	}
	f.lastUpsert = cluster
	if f.clusters == nil {
		f.clusters = map[string]storage.Cluster{}
	}
	f.clusters[cluster.ID] = cluster
	return nil
}

func (f *fakeClusterStore) DeleteCluster(_ context.Context, id string) error {
	if f.deleteErr != nil {
		return f.deleteErr
	}
	if _, ok := f.clusters[id]; !ok {
		return storage.ErrNotFound
	}
	delete(f.clusters, id)
	f.deletedID = id
	return nil
}

func (f *fakeClusterStore) ExportClusterSettings(context.Context) ([]storage.ClusterExport, error) {
	if f.exportErr != nil {
		return nil, f.exportErr
	}
	if f.exportClusters != nil {
		return f.exportClusters, nil
	}
	clusters := make([]storage.ClusterExport, 0, len(f.clusters))
	for _, cluster := range f.clusters {
		clusters = append(clusters, storage.ClusterExport{
			ID:               cluster.ID,
			Name:             cluster.Name,
			BootstrapServers: cluster.BootstrapServers,
			TLSEnabled:       cluster.TLSEnabled,
			SASLMechanism:    cluster.SASLMechanism,
			Description:      cluster.Description,
			ReadOnly:         cluster.ReadOnly,
			Enabled:          cluster.Enabled,
		})
	}
	return clusters, nil
}

func (f *fakeClusterStore) ImportClusterSettings(_ context.Context, clusters []storage.ClusterExport) error {
	if f.importErr != nil {
		return f.importErr
	}
	f.imported = append([]storage.ClusterExport(nil), clusters...)
	return nil
}

func (f *fakeClusterStore) GetClusterTLSMaterials(context.Context, string) (storage.ClusterTLSMaterials, error) {
	return f.tlsMaterials, nil
}

func (f *fakeClusterStore) GetKafkaSecret(_ context.Context, ref string) (storage.KafkaSecret, error) {
	secret, ok := f.kafkaSecrets[ref]
	if !ok {
		return storage.KafkaSecret{}, storage.ErrNotFound
	}
	return secret, nil
}

func (f *fakeClusterStore) UpsertClusterWithAudit(ctx context.Context, cluster storage.Cluster, event storage.AuditEvent) error {
	if f.auditErr != nil {
		return f.auditErr
	}
	if err := f.UpsertCluster(ctx, cluster); err != nil {
		return err
	}
	f.auditEvents = append(f.auditEvents, event)
	return nil
}

func (f *fakeClusterStore) SaveClusterConfigurationWithAudit(ctx context.Context, cluster storage.Cluster, materials storage.ClusterTLSMaterials, credentials *storage.KafkaSecret, event storage.AuditEvent) error {
	if f.auditErr != nil {
		return f.auditErr
	}
	if err := f.UpsertCluster(ctx, cluster); err != nil {
		return err
	}
	f.tlsMaterials = materials
	if credentials != nil {
		copy := *credentials
		f.lastCredentials = &copy
	}
	f.auditEvents = append(f.auditEvents, event)
	return nil
}

func (f *fakeClusterStore) DeleteClusterWithAudit(ctx context.Context, id string, event storage.AuditEvent) error {
	if f.auditErr != nil {
		return f.auditErr
	}
	if err := f.DeleteCluster(ctx, id); err != nil {
		return err
	}
	f.auditEvents = append(f.auditEvents, event)
	return nil
}

func (f *fakeClusterStore) ImportClusterSettingsWithAudit(ctx context.Context, clusters []storage.ClusterExport, event storage.AuditEvent) error {
	if f.auditErr != nil {
		return f.auditErr
	}
	if err := f.ImportClusterSettings(ctx, clusters); err != nil {
		return err
	}
	f.auditEvents = append(f.auditEvents, event)
	return nil
}

type fakeAuditStore struct {
	events    []storage.AuditEvent
	err       error
	lastLimit int
	lastPage  storage.AuditListRequest
	recorded  []storage.AuditEvent
}

func (f *fakeAuditStore) ListAuditEvents(_ context.Context, limit int) ([]storage.AuditEvent, error) {
	f.lastLimit = limit
	if f.err != nil {
		return nil, f.err
	}
	return f.events, nil
}

func (f *fakeAuditStore) ListAuditEventsPage(_ context.Context, request storage.AuditListRequest) (storage.AuditListPage, error) {
	f.lastPage = request
	if f.err != nil {
		return storage.AuditListPage{}, f.err
	}
	filtered := make([]storage.AuditEvent, 0, len(f.events))
	for _, event := range f.events {
		if request.CursorID > 0 && event.ID >= request.CursorID {
			continue
		}
		filtered = append(filtered, event)
	}
	page := storage.AuditListPage{Events: filtered, Total: len(f.events)}
	if request.Limit > 0 && len(page.Events) > request.Limit {
		page.Events = page.Events[:request.Limit]
		page.NextCursorID = page.Events[len(page.Events)-1].ID
	}
	return page, nil
}

func (f *fakeAuditStore) RecordAuditEvent(_ context.Context, event storage.AuditEvent) (int64, error) {
	if f.err != nil {
		return 0, f.err
	}
	f.recorded = append(f.recorded, event)
	return int64(len(f.recorded)), nil
}

type fakeSchemaRegistryReader struct {
	subjects       []schemaregistry.Subject
	versions       []int
	schema         schemaregistry.Schema
	globalCompat   schemaregistry.Compatibility
	subjectCompat  schemaregistry.Compatibility
	capabilities   schemaregistry.Capabilities
	referencedBy   []int
	versionsByID   map[int][]schemaregistry.SchemaVersion
	err            error
	lastSubject    string
	lastVersion    int
	lastConfigSubj string
	deleteSubjects []schemaregistry.DeleteSubjectRequest
	deleteVersions []schemaregistry.DeleteSubjectVersionRequest
	configURLs     []string
	registerCalls  int
}

func (f *fakeSchemaRegistryReader) ListSubjects(_ context.Context, cfg schemaregistry.Config) ([]schemaregistry.Subject, error) {
	f.configURLs = append(f.configURLs, cfg.URL)
	if f.err != nil {
		return nil, f.err
	}
	return f.subjects, nil
}

func (f *fakeSchemaRegistryReader) ListSubjectVersions(_ context.Context, _ schemaregistry.Config, subject string) ([]int, error) {
	f.lastSubject = subject
	if f.err != nil {
		return nil, f.err
	}
	return f.versions, nil
}

func (f *fakeSchemaRegistryReader) GetSchema(_ context.Context, _ schemaregistry.Config, subject string, version int) (schemaregistry.Schema, error) {
	f.lastSubject = subject
	f.lastVersion = version
	if f.err != nil {
		return schemaregistry.Schema{}, f.err
	}
	return f.schema, nil
}

func (f *fakeSchemaRegistryReader) GetSchemaByID(_ context.Context, _ schemaregistry.Config, id int) (schemaregistry.Schema, error) {
	if f.err != nil {
		return schemaregistry.Schema{}, f.err
	}
	schema := f.schema
	schema.ID = id
	return schema, nil
}

func (f *fakeSchemaRegistryReader) ListSchemaVersionsByID(_ context.Context, _ schemaregistry.Config, id int) ([]schemaregistry.SchemaVersion, error) {
	if f.err != nil {
		return nil, f.err
	}
	if f.versionsByID != nil {
		return f.versionsByID[id], nil
	}
	versions := make([]schemaregistry.SchemaVersion, 0, len(f.versions))
	for _, version := range f.versions {
		versions = append(versions, schemaregistry.SchemaVersion{Subject: f.schema.Subject, Version: version})
	}
	return versions, nil
}

func (f *fakeSchemaRegistryReader) ListReferencedBy(_ context.Context, _ schemaregistry.Config, _ string, _ int) ([]int, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.referencedBy, nil
}

func (f *fakeSchemaRegistryReader) GetGlobalCompatibility(context.Context, schemaregistry.Config) (schemaregistry.Compatibility, error) {
	if f.err != nil {
		return schemaregistry.Compatibility{}, f.err
	}
	return f.globalCompat, nil
}

func (f *fakeSchemaRegistryReader) GetSubjectCompatibility(_ context.Context, _ schemaregistry.Config, subject string) (schemaregistry.Compatibility, error) {
	f.lastConfigSubj = subject
	if f.err != nil {
		return schemaregistry.Compatibility{}, f.err
	}
	return f.subjectCompat, nil
}

func (f *fakeSchemaRegistryReader) DiscoverCapabilities(context.Context, schemaregistry.Config) (schemaregistry.Capabilities, error) {
	if len(f.capabilities.SchemaTypes) == 0 {
		return schemaregistry.Capabilities{SchemaTypes: []string{"AVRO", "JSON", "PROTOBUF"}}, f.err
	}
	return f.capabilities, f.err
}

func (f *fakeSchemaRegistryReader) CheckCompatibility(context.Context, schemaregistry.Config, schemaregistry.RegisterSchemaRequest) (schemaregistry.CompatibilityCheck, error) {
	return schemaregistry.CompatibilityCheck{Compatible: true}, f.err
}

func (f *fakeSchemaRegistryReader) RegisterSchema(_ context.Context, _ schemaregistry.Config, request schemaregistry.RegisterSchemaRequest) (schemaregistry.RegisterSchemaResult, error) {
	f.registerCalls++
	f.lastSubject = request.Subject
	return schemaregistry.RegisterSchemaResult{ID: 42}, f.err
}

func (f *fakeSchemaRegistryReader) UpdateCompatibility(_ context.Context, _ schemaregistry.Config, request schemaregistry.UpdateCompatibilityRequest) (schemaregistry.Compatibility, error) {
	return schemaregistry.Compatibility{Level: request.Level}, f.err
}

func (f *fakeSchemaRegistryReader) DeleteSubjectCompatibility(_ context.Context, _ schemaregistry.Config, _ string) (schemaregistry.Compatibility, error) {
	return schemaregistry.Compatibility{Level: f.globalCompat.Level, Inherited: true}, f.err
}

func (f *fakeSchemaRegistryReader) DeleteSubject(_ context.Context, _ schemaregistry.Config, request schemaregistry.DeleteSubjectRequest) ([]int, error) {
	f.deleteSubjects = append(f.deleteSubjects, request)
	return append([]int(nil), f.versions...), f.err
}

func (f *fakeSchemaRegistryReader) DeleteSubjectVersion(_ context.Context, _ schemaregistry.Config, request schemaregistry.DeleteSubjectVersionRequest) (int, error) {
	f.deleteVersions = append(f.deleteVersions, request)
	return request.Version, f.err
}

type fakeKSQLDBReader struct {
	info       ksqldb.ServerInfo
	objects    []ksqldb.Object
	detail     ksqldb.Detail
	query      ksqldb.QueryResult
	err        error
	lastSource string
	lastQuery  string
	lastLimit  int
	lastSQL    string
	terminated string
}

func (f *fakeKSQLDBReader) ServerInfo(context.Context, ksqldb.Config) (ksqldb.ServerInfo, error) {
	if f.err != nil {
		return ksqldb.ServerInfo{}, f.err
	}
	return f.info, nil
}

func (f *fakeKSQLDBReader) ListMetadata(context.Context, ksqldb.Config) ([]ksqldb.Object, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.objects, nil
}

func (f *fakeKSQLDBReader) DescribeSource(_ context.Context, _ ksqldb.Config, source string) (ksqldb.Detail, error) {
	f.lastSource = source
	if f.err != nil {
		return ksqldb.Detail{}, f.err
	}
	return f.detail, nil
}

func (f *fakeKSQLDBReader) ExplainQuery(_ context.Context, _ ksqldb.Config, id string) (ksqldb.Detail, error) {
	f.lastQuery = id
	if f.err != nil {
		return ksqldb.Detail{}, f.err
	}
	return f.detail, nil
}

func (f *fakeKSQLDBReader) PullQuery(_ context.Context, _ ksqldb.Config, source string, limit int) (ksqldb.QueryResult, error) {
	f.lastSource = source
	f.lastLimit = limit
	if f.err != nil {
		return ksqldb.QueryResult{}, f.err
	}
	return f.query, nil
}

func (f *fakeKSQLDBReader) PullSQL(_ context.Context, _ ksqldb.Config, sql string, limits ksqldb.QueryLimits) (ksqldb.QueryResult, ksqldb.QueryStats, error) {
	f.lastSQL = sql
	f.lastLimit = limits.Rows
	if f.err != nil {
		return ksqldb.QueryResult{}, ksqldb.QueryStats{}, f.err
	}
	return f.query, ksqldb.QueryStats{Rows: len(f.query.Rows), Bytes: 64, Elapsed: time.Millisecond}, nil
}

func (f *fakeKSQLDBReader) StreamQuery(_ context.Context, _ ksqldb.Config, sql string, _ ksqldb.QueryLimits, emit func(ksqldb.StreamItem) error) (ksqldb.QueryStats, error) {
	f.lastSQL = sql
	if f.err != nil {
		return ksqldb.QueryStats{}, f.err
	}
	if err := emit(ksqldb.StreamItem{Sequence: 0, Row: true, Payload: []byte(`{"row":{"columns":[1]}}`)}); err != nil {
		return ksqldb.QueryStats{}, err
	}
	return ksqldb.QueryStats{Rows: 1, Bytes: 23, Elapsed: time.Millisecond}, nil
}

func (f *fakeKSQLDBReader) ExecuteStatement(_ context.Context, _ ksqldb.Config, sql string) (ksqldb.StatementResult, error) {
	f.lastSQL = sql
	if f.err != nil {
		return ksqldb.StatementResult{}, f.err
	}
	analysis, err := ksqldb.AnalyzeStatement(sql)
	return ksqldb.StatementResult{Analysis: analysis, Message: "accepted"}, err
}

func (f *fakeKSQLDBReader) TerminateQuery(_ context.Context, _ ksqldb.Config, id string) error {
	f.terminated = id
	return f.err
}
