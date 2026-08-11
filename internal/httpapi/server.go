package httpapi

import (
	"context"
	"io"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/connectinstaller"
	"github.com/RootShell-coder/kafka-menu/internal/identity"
	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/kafkaconnect"
	"github.com/RootShell-coder/kafka-menu/internal/ksqldb"
	"github.com/RootShell-coder/kafka-menu/internal/operations"
	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type Server struct {
	version                    string
	kafka                      KafkaMetadataReader
	cluster                    kafka.ClusterConfig
	clusters                   ClusterStore
	brokerTopology             BrokerTopologyStore
	brokerRefresh              BrokerRefreshTrigger
	clusterMutations           AuditedClusterMutationStore
	sessionClusters            SessionClusterStore
	platformEndpoints          PlatformEndpointStore
	audit                      AuditStore
	access                     AccessStore
	settings                   SettingReader
	settingMutations           SettingMutationStore
	accessMutations            AuditedAccessMutationStore
	clusterAssignmentMutations ClusterAssignmentMutationStore
	certificateMaterials       CertificateMaterialStore
	certificateMutations       CertificateMaterialMutator
	kerberosMaterials          KerberosMaterialStore
	kerberosMutations          KerberosMaterialMutator
	tlsMaterials               TLSMaterialValidator
	schema                     SchemaRegistryReader
	schemaURL                  string
	ksql                       KSQLDBReader
	ksqlURL                    string
	connect                    KafkaConnectReader
	connectURL                 string
	connectPluginInstaller     connectPluginInstaller
	rootSessions               *identity.RootSessionManager
	oidcSessions               OIDCSessionProvider
	requestLimit               time.Duration
	csrfSecret                 []byte
	requireAuthentication      bool
	rootLoginByIP              *attemptLimiter
	rootLoginGlobal            *attemptLimiter
	oidcLoginByIP              *attemptLimiter
	oidcLoginGlobal            *attemptLimiter
	watchers                   *SessionWatcherRegistry
	operations                 OperationStore
	reassignmentOperations     ReassignmentOperationManager
}

type Options struct {
	Version                    string
	Kafka                      KafkaMetadataReader
	Cluster                    kafka.ClusterConfig
	Clusters                   ClusterStore
	BrokerTopology             BrokerTopologyStore
	BrokerRefresh              BrokerRefreshTrigger
	ClusterMutations           AuditedClusterMutationStore
	SessionClusters            SessionClusterStore
	PlatformEndpoints          PlatformEndpointStore
	Audit                      AuditStore
	Access                     AccessStore
	Settings                   SettingReader
	SettingMutations           SettingMutationStore
	AccessMutations            AuditedAccessMutationStore
	ClusterAssignmentMutations ClusterAssignmentMutationStore
	CertificateMaterials       CertificateMaterialStore
	CertificateMutations       CertificateMaterialMutator
	KerberosMaterials          KerberosMaterialStore
	KerberosMutations          KerberosMaterialMutator
	TLSMaterials               TLSMaterialValidator
	SchemaRegistry             SchemaRegistryReader
	SchemaRegistryURL          string
	KSQLDB                     KSQLDBReader
	KSQLDBURL                  string
	KafkaConnect               KafkaConnectReader
	KafkaConnectURL            string
	ConnectPluginInstaller     connectPluginInstaller
	RootSessions               *identity.RootSessionManager
	OIDCSessions               OIDCSessionProvider
	RequestLimit               time.Duration
	CSRFSecret                 []byte
	RequireAuthentication      bool
	Watchers                   *SessionWatcherRegistry
	Operations                 OperationStore
	ReassignmentOperations     ReassignmentOperationManager
}

type KafkaMetadataReader interface {
	TestConnection(context.Context, kafka.ClusterConfig) (kafka.ClusterInfo, error)
	TestConnectionWithSecret(context.Context, kafka.ClusterConfig, kafka.ClusterSecret) (kafka.ClusterInfo, error)
	ListBrokers(context.Context, kafka.ClusterConfig) ([]kafka.Broker, int32, error)
	ProbeBrokers(context.Context, kafka.ClusterConfig, []kafka.Broker) []kafka.Broker
	ListBrokerReplicaMetrics(context.Context, kafka.ClusterConfig, []int32) ([]kafka.BrokerReplicaMetrics, error)
	ListAPIVersions(context.Context, kafka.ClusterConfig) ([]kafka.APIVersion, error)
	GetClusterFeatureSnapshot(context.Context, kafka.ClusterConfig) (kafka.ClusterFeatureSnapshot, error)
	ListClusterFeatureLevels(context.Context, kafka.ClusterConfig) (kafka.ClusterFeatureLevels, error)
	PlanClusterFeatureUpdates(context.Context, kafka.ClusterConfig, []kafka.ClusterFeatureUpdate) (kafka.ClusterFeatureUpdatePlan, error)
	ListBrokerLogDirectories(context.Context, kafka.ClusterConfig, kafka.ListBrokerLogDirectoriesRequest) (kafka.BrokerLogDirectoryPage, error)
	ListBrokerConfigPage(context.Context, kafka.ClusterConfig, kafka.ListBrokerConfigsRequest) (kafka.BrokerConfigPage, error)
	AlterBrokerConfigs(context.Context, kafka.ClusterConfig, kafka.AlterBrokerConfigsRequest) (kafka.OperationResult, error)
	ListTopics(context.Context, kafka.ClusterConfig) ([]kafka.TopicSummary, error)
	DescribeTopics(context.Context, kafka.ClusterConfig, []string) ([]kafka.TopicDetail, error)
	CreateTopic(context.Context, kafka.ClusterConfig, kafka.CreateTopicRequest) (kafka.OperationResult, error)
	DeleteTopic(context.Context, kafka.ClusterConfig, kafka.DeleteTopicRequest) (kafka.OperationResult, error)
	CreatePartitions(context.Context, kafka.ClusterConfig, kafka.CreatePartitionsRequest) (kafka.OperationResult, error)
	AlterTopicConfigs(context.Context, kafka.ClusterConfig, kafka.AlterTopicConfigsRequest) (kafka.OperationResult, error)
	ListConsumerGroups(context.Context, kafka.ClusterConfig) ([]kafka.ConsumerGroupSummary, error)
	ListConsumerGroupOffsetsBatch(context.Context, kafka.ClusterConfig, []string) (map[string][]kafka.GroupOffsetSummary, error)
	DescribeConsumerGroup(context.Context, kafka.ClusterConfig, string) (kafka.ConsumerGroupDetail, error)
	ListConsumerGroupOffsets(context.Context, kafka.ClusterConfig, string) ([]kafka.GroupOffsetSummary, error)
	ResetConsumerGroupOffsets(context.Context, kafka.ClusterConfig, kafka.ResetConsumerGroupOffsetsRequest) (kafka.ResetConsumerGroupOffsetsResult, error)
	ReadMessages(context.Context, kafka.ClusterConfig, kafka.ReadMessagesRequest) ([]kafka.MessageRecord, error)
	ProduceMessage(context.Context, kafka.ClusterConfig, kafka.ProduceMessageRequest) (kafka.ProduceMessageResult, error)
	ProduceMessageBatch(context.Context, kafka.ClusterConfig, kafka.ProduceMessageBatchRequest) (kafka.ProduceMessageBatchResult, error)
	DeleteRecords(context.Context, kafka.ClusterConfig, kafka.DeleteRecordsRequest) (kafka.DeleteRecordsResult, error)
	ListACLs(context.Context, kafka.ClusterConfig) ([]kafka.ACLBinding, error)
	CreateACLBatch(context.Context, kafka.ClusterConfig, kafka.CreateACLBatchRequest) (kafka.OperationResult, error)
	DeleteACL(context.Context, kafka.ClusterConfig, kafka.DeleteACLRequest) (kafka.DeleteACLResult, error)
	ListClientQuotas(context.Context, kafka.ClusterConfig) ([]kafka.ClientQuota, error)
	AlterClientQuota(context.Context, kafka.ClusterConfig, kafka.AlterClientQuotaRequest) (kafka.OperationResult, error)
	ListSCRAMCredentials(context.Context, kafka.ClusterConfig) ([]kafka.SCRAMCredential, error)
	UpsertSCRAMCredential(context.Context, kafka.ClusterConfig, kafka.UpsertSCRAMCredentialRequest) (kafka.OperationResult, error)
	DeleteSCRAMCredential(context.Context, kafka.ClusterConfig, kafka.DeleteSCRAMCredentialRequest) (kafka.OperationResult, error)
	ListPartitionReassignments(context.Context, kafka.ClusterConfig) ([]kafka.PartitionReassignment, error)
	PlanPartitionReassignment(context.Context, kafka.ClusterConfig, kafka.PartitionReassignmentRequest) (kafka.PartitionReassignmentPlan, error)
}

type BrokerTopologyStore interface {
	ReplaceBrokerTopology(context.Context, string, []storage.BrokerTopologyEntry) error
	GetBrokerTopology(context.Context, string) ([]storage.BrokerTopologyEntry, error)
}

type BrokerRefreshTrigger interface {
	Trigger(string)
}

type OperationStore interface {
	ListOperations(context.Context, string, string, string, int) ([]storage.OperationRecord, error)
	ListOperationsPage(context.Context, storage.OperationListRequest) (storage.OperationPage, error)
	CreateOperation(context.Context, storage.OperationRecord) (storage.OperationRecord, bool, error)
	UpdateOperation(context.Context, string, storage.OperationStatus, string, string) (storage.OperationRecord, error)
}

type ReassignmentOperationManager interface {
	SubmitAlter(context.Context, operations.RequestIdentity, kafka.PartitionReassignmentPlan) (storage.OperationRecord, bool, error)
	SubmitCancel(context.Context, operations.RequestIdentity, kafka.CancelPartitionReassignmentsRequest) (storage.OperationRecord, bool, error)
	SubmitPreferredLeaders(context.Context, operations.RequestIdentity, kafka.ElectPreferredLeadersRequest) (storage.OperationRecord, bool, error)
	SubmitUncleanLeaders(context.Context, operations.RequestIdentity, kafka.ElectUncleanLeadersRequest) (storage.OperationRecord, bool, error)
	SubmitClusterFeatureUpdates(context.Context, operations.RequestIdentity, kafka.ClusterFeatureUpdatePlan) (storage.OperationRecord, bool, error)
	SubmitConsumerOffsetReset(context.Context, operations.RequestIdentity, kafka.ResetConsumerGroupOffsetsRequest, kafka.ResetConsumerGroupOffsetsResult) (storage.OperationRecord, bool, error)
	SubmitConsumerOffsetDelete(context.Context, operations.RequestIdentity, kafka.DeleteConsumerGroupOffsetRequest) (storage.OperationRecord, bool, error)
	SubmitConsumerGroupDelete(context.Context, operations.RequestIdentity, kafka.DeleteConsumerGroupRequest) (storage.OperationRecord, bool, error)
	SubmitConsumerRemoveMembers(context.Context, operations.RequestIdentity, kafka.RemoveConsumerGroupMembersRequest) (storage.OperationRecord, bool, error)
	SubmitBrokerConfigs(context.Context, operations.RequestIdentity, kafka.AlterBrokerConfigsRequest) (storage.OperationRecord, kafka.OperationResult, bool, error)
	SubmitCreateTopic(context.Context, operations.RequestIdentity, kafka.CreateTopicRequest) (storage.OperationRecord, kafka.OperationResult, bool, error)
	SubmitDeleteTopic(context.Context, operations.RequestIdentity, kafka.DeleteTopicRequest) (storage.OperationRecord, kafka.OperationResult, bool, error)
	SubmitCreatePartitions(context.Context, operations.RequestIdentity, kafka.CreatePartitionsRequest) (storage.OperationRecord, kafka.OperationResult, bool, error)
	SubmitAlterTopicConfigs(context.Context, operations.RequestIdentity, kafka.AlterTopicConfigsRequest) (storage.OperationRecord, kafka.OperationResult, bool, error)
	SubmitAlterClientQuota(context.Context, operations.RequestIdentity, kafka.AlterClientQuotaRequest) (storage.OperationRecord, kafka.OperationResult, bool, error)
	SubmitCreateACLs(context.Context, operations.RequestIdentity, kafka.CreateACLBatchRequest) (storage.OperationRecord, kafka.OperationResult, bool, error)
	SubmitDeleteACLs(context.Context, operations.RequestIdentity, kafka.DeleteACLRequest, []kafka.ACLBinding) (storage.OperationRecord, kafka.OperationResult, bool, error)
	SubmitUpsertSCRAM(context.Context, operations.RequestIdentity, kafka.UpsertSCRAMCredentialRequest) (storage.OperationRecord, kafka.OperationResult, bool, error)
	SubmitDeleteSCRAM(context.Context, operations.RequestIdentity, kafka.DeleteSCRAMCredentialRequest) (storage.OperationRecord, kafka.OperationResult, bool, error)
	SubmitDeleteRecords(context.Context, operations.RequestIdentity, kafka.DeleteRecordsRequest) (storage.OperationRecord, kafka.DeleteRecordsResult, bool, error)
	SubmitProduceMessage(context.Context, operations.RequestIdentity, kafka.ProduceMessageRequest) (storage.OperationRecord, kafka.ProduceMessageResult, bool, error)
	SubmitProduceMessageBatch(context.Context, operations.RequestIdentity, kafka.ProduceMessageBatchRequest) (storage.OperationRecord, kafka.ProduceMessageBatchResult, bool, error)
}

type ClusterStore interface {
	ListClusters(context.Context) ([]storage.Cluster, error)
	GetCluster(context.Context, string) (storage.Cluster, error)
	UpsertCluster(context.Context, storage.Cluster) error
	DeleteCluster(context.Context, string) error
	ExportClusterSettings(context.Context) ([]storage.ClusterExport, error)
	ImportClusterSettings(context.Context, []storage.ClusterExport) error
	GetClusterTLSMaterials(context.Context, string) (storage.ClusterTLSMaterials, error)
	GetKafkaSecret(context.Context, string) (storage.KafkaSecret, error)
}

type AuditedClusterMutationStore interface {
	UpsertClusterWithAudit(context.Context, storage.Cluster, storage.AuditEvent) error
	SaveClusterConfigurationWithAudit(context.Context, storage.Cluster, storage.ClusterTLSMaterials, *storage.KafkaSecret, storage.AuditEvent) error
	DeleteClusterWithAudit(context.Context, string, storage.AuditEvent) error
	ImportClusterSettingsWithAudit(context.Context, []storage.ClusterExport, storage.AuditEvent) error
}

type AuditStore interface {
	ListAuditEvents(context.Context, int) ([]storage.AuditEvent, error)
	ListAuditEventsPage(context.Context, storage.AuditListRequest) (storage.AuditListPage, error)
	RecordAuditEvent(context.Context, storage.AuditEvent) (int64, error)
}

type AccessStore interface {
	ListAccessGroups(context.Context) ([]storage.AccessGroup, error)
	GetAccessGroup(context.Context, string) (storage.AccessGroup, error)
	UpsertAccessGroup(context.Context, storage.AccessGroup) error
	DeleteAccessGroup(context.Context, string) error
	ListUserGroupAssignments(context.Context) ([]storage.UserGroupAssignment, error)
	ListUserGroupAssignmentsForPrincipal(context.Context, string, string) ([]storage.UserGroupAssignment, error)
	UpsertIdentityPrincipal(context.Context, storage.IdentityPrincipal) error
	GetIdentityPrincipal(context.Context, string, string) (storage.IdentityPrincipal, error)
	ListIdentityPrincipals(context.Context) ([]storage.IdentityPrincipal, error)
	ListClusterUserAssignments(context.Context, string) ([]storage.ClusterUserAssignment, error)
}

type AuditedAccessMutationStore interface {
	UpsertAccessGroupWithAudit(context.Context, storage.AccessGroup, storage.AuditEvent) error
	DeleteAccessGroupWithAudit(context.Context, string, storage.AuditEvent) error
	ReplaceUserGroupAssignmentsWithAudit(context.Context, string, string, []string, storage.AuditEvent) error
	UpsertAccessRoleWithAudit(context.Context, storage.AccessRole, storage.AuditEvent) error
	DeleteAccessRoleWithAudit(context.Context, string, storage.AuditEvent) error
}

type ClusterAssignmentMutationStore interface {
	AssignClusterUserWithAudit(context.Context, storage.ClusterUserAssignment, storage.AuditEvent) error
	DeleteClusterUserAssignmentWithAudit(context.Context, string, string, string, storage.AuditEvent) error
}

type CertificateMaterialStore interface {
	ListCertificateMaterials(context.Context) ([]storage.CertificateMaterial, error)
	GetCertificateMaterial(context.Context, string) (storage.CertificateMaterial, error)
}

type CertificateMaterialMutator interface {
	Add(context.Context, string, string, []byte, storage.AuditEvent) error
	Replace(context.Context, string, []byte, storage.AuditEvent) error
	Delete(context.Context, string, storage.AuditEvent) error
}

type KerberosMaterialStore interface {
	ListKerberosMaterials(context.Context) ([]storage.KerberosMaterial, error)
	GetKerberosMaterial(context.Context, string) (storage.KerberosMaterial, error)
}

type KerberosMaterialMutator interface {
	Add(context.Context, string, string, []byte, storage.AuditEvent) error
	Replace(context.Context, string, []byte, storage.AuditEvent) error
	Delete(context.Context, string, storage.AuditEvent) error
}

type TLSMaterialValidator interface {
	ValidateTLSMaterials(string, string, string) error
}

type OIDCSessionProvider interface {
	Available() bool
	BeginLogin() (string, string, error)
	CompleteLogin(context.Context, string, string, string) (identity.OIDCSession, string, error)
	Session(string) (identity.OIDCSession, bool)
	Logout(string) bool
	ActiveSessions(identity.Principal) int
	RevokePrincipalSessions(identity.Principal) int
	ProviderLogoutURL() string
}

type SchemaRegistryReader interface {
	ListSubjects(context.Context, schemaregistry.Config) ([]schemaregistry.Subject, error)
	ListSubjectVersions(context.Context, schemaregistry.Config, string) ([]int, error)
	GetSchema(context.Context, schemaregistry.Config, string, int) (schemaregistry.Schema, error)
	GetSchemaByID(context.Context, schemaregistry.Config, int) (schemaregistry.Schema, error)
	ListSchemaVersionsByID(context.Context, schemaregistry.Config, int) ([]schemaregistry.SchemaVersion, error)
	ListReferencedBy(context.Context, schemaregistry.Config, string, int) ([]int, error)
	GetGlobalCompatibility(context.Context, schemaregistry.Config) (schemaregistry.Compatibility, error)
	GetSubjectCompatibility(context.Context, schemaregistry.Config, string) (schemaregistry.Compatibility, error)
	DiscoverCapabilities(context.Context, schemaregistry.Config) (schemaregistry.Capabilities, error)
	CheckCompatibility(context.Context, schemaregistry.Config, schemaregistry.RegisterSchemaRequest) (schemaregistry.CompatibilityCheck, error)
	RegisterSchema(context.Context, schemaregistry.Config, schemaregistry.RegisterSchemaRequest) (schemaregistry.RegisterSchemaResult, error)
	UpdateCompatibility(context.Context, schemaregistry.Config, schemaregistry.UpdateCompatibilityRequest) (schemaregistry.Compatibility, error)
	DeleteSubjectCompatibility(context.Context, schemaregistry.Config, string) (schemaregistry.Compatibility, error)
	DeleteSubject(context.Context, schemaregistry.Config, schemaregistry.DeleteSubjectRequest) ([]int, error)
	DeleteSubjectVersion(context.Context, schemaregistry.Config, schemaregistry.DeleteSubjectVersionRequest) (int, error)
}

type KSQLDBReader interface {
	ServerInfo(context.Context, ksqldb.Config) (ksqldb.ServerInfo, error)
	ListMetadata(context.Context, ksqldb.Config) ([]ksqldb.Object, error)
	DescribeSource(context.Context, ksqldb.Config, string) (ksqldb.Detail, error)
	ExplainQuery(context.Context, ksqldb.Config, string) (ksqldb.Detail, error)
	PullQuery(context.Context, ksqldb.Config, string, int) (ksqldb.QueryResult, error)
	PullSQL(context.Context, ksqldb.Config, string, ksqldb.QueryLimits) (ksqldb.QueryResult, ksqldb.QueryStats, error)
	StreamQuery(context.Context, ksqldb.Config, string, ksqldb.QueryLimits, func(ksqldb.StreamItem) error) (ksqldb.QueryStats, error)
	ExecuteStatement(context.Context, ksqldb.Config, string) (ksqldb.StatementResult, error)
	TerminateQuery(context.Context, ksqldb.Config, string) error
}

type KafkaConnectReader interface {
	ListConnectors(context.Context, kafkaconnect.Config) (kafkaconnect.ConnectorSnapshot, error)
	ListPlugins(context.Context, kafkaconnect.Config) ([]kafkaconnect.Plugin, error)
	ValidateConfig(context.Context, kafkaconnect.Config, string, map[string]string) (kafkaconnect.Validation, error)
	GetConnectorConfig(context.Context, kafkaconnect.Config, string) (map[string]string, error)
	CreateConnector(context.Context, kafkaconnect.Config, string, map[string]string) error
	UpdateConnector(context.Context, kafkaconnect.Config, string, map[string]string) error
	DeleteConnector(context.Context, kafkaconnect.Config, string) error
	PauseConnector(context.Context, kafkaconnect.Config, string) error
	ResumeConnector(context.Context, kafkaconnect.Config, string) error
	StopConnector(context.Context, kafkaconnect.Config, string) error
	RestartConnector(context.Context, kafkaconnect.Config, string, bool, bool) error
	RestartTask(context.Context, kafkaconnect.Config, string, int) error
	ConnectorStatus(context.Context, kafkaconnect.Config, string) (kafkaconnect.Connector, error)
	GetConnectorOffsets(context.Context, kafkaconnect.Config, string) (kafkaconnect.ConnectorOffsets, error)
	AlterConnectorOffsets(context.Context, kafkaconnect.Config, string, []kafkaconnect.ConnectorOffset) error
	ResetConnectorOffsets(context.Context, kafkaconnect.Config, string) error
}

type connectPluginInstaller interface {
	Available(context.Context, string) error
	List(context.Context, string) ([]connectinstaller.Component, error)
	Stage(context.Context, string, connectinstaller.Component, io.Reader) (connectinstaller.StagedArchive, error)
	Install(context.Context, string, connectinstaller.StagedArchive) (connectinstaller.Result, error)
	Remove(context.Context, string, string) (connectinstaller.Result, error)
}

func New(options Options) Server {
	version := options.Version
	if version == "" {
		version = "dev"
	}
	cluster := options.Cluster
	if cluster.ID == "" {
		cluster.ID = "local-kafka"
	}
	if cluster.Name == "" {
		cluster.Name = "Local Kafka"
	}
	if cluster.Timeout <= 0 {
		cluster.Timeout = 10 * time.Second
	}
	requestLimit := options.RequestLimit
	if requestLimit <= 0 {
		requestLimit = cluster.Timeout
	}
	clusterMutations := options.ClusterMutations
	if clusterMutations == nil {
		clusterMutations, _ = options.Clusters.(AuditedClusterMutationStore)
	}
	accessMutations := options.AccessMutations
	if accessMutations == nil {
		accessMutations, _ = options.Access.(AuditedAccessMutationStore)
	}
	clusterAssignmentMutations := options.ClusterAssignmentMutations
	if clusterAssignmentMutations == nil {
		clusterAssignmentMutations, _ = options.Access.(ClusterAssignmentMutationStore)
	}
	sessionClusters := options.SessionClusters
	if sessionClusters == nil {
		sessionClusters, _ = options.Clusters.(SessionClusterStore)
	}
	platformEndpoints := options.PlatformEndpoints
	if platformEndpoints == nil {
		platformEndpoints, _ = options.Clusters.(PlatformEndpointStore)
	}
	brokerTopology := options.BrokerTopology
	if brokerTopology == nil {
		brokerTopology, _ = options.Clusters.(BrokerTopologyStore)
	}
	settingMutations := options.SettingMutations
	if settingMutations == nil {
		settingMutations, _ = options.Settings.(SettingMutationStore)
	}
	watchers := options.Watchers
	if watchers == nil {
		watchers = NewSessionWatcherRegistry()
	}
	return Server{
		version:                    version,
		kafka:                      options.Kafka,
		cluster:                    cluster,
		clusters:                   options.Clusters,
		brokerTopology:             brokerTopology,
		brokerRefresh:              options.BrokerRefresh,
		clusterMutations:           clusterMutations,
		sessionClusters:            sessionClusters,
		platformEndpoints:          platformEndpoints,
		audit:                      options.Audit,
		access:                     options.Access,
		settings:                   options.Settings,
		settingMutations:           settingMutations,
		accessMutations:            accessMutations,
		clusterAssignmentMutations: clusterAssignmentMutations,
		certificateMaterials:       options.CertificateMaterials,
		certificateMutations:       options.CertificateMutations,
		kerberosMaterials:          options.KerberosMaterials,
		kerberosMutations:          options.KerberosMutations,
		tlsMaterials:               options.TLSMaterials,
		schema:                     options.SchemaRegistry,
		schemaURL:                  options.SchemaRegistryURL,
		ksql:                       options.KSQLDB,
		ksqlURL:                    options.KSQLDBURL,
		connect:                    options.KafkaConnect,
		connectURL:                 options.KafkaConnectURL,
		connectPluginInstaller:     options.ConnectPluginInstaller,
		rootSessions:               options.RootSessions,
		oidcSessions:               options.OIDCSessions,
		requestLimit:               requestLimit,
		csrfSecret:                 csrfSecret(options.CSRFSecret),
		requireAuthentication:      options.RequireAuthentication,
		rootLoginByIP:              newAttemptLimiter(5, time.Minute, 10000),
		rootLoginGlobal:            newAttemptLimiter(100, time.Minute, 1),
		oidcLoginByIP:              newAttemptLimiter(30, time.Minute, 10000),
		oidcLoginGlobal:            newAttemptLimiter(1000, time.Minute, 1),
		watchers:                   watchers,
		operations:                 options.Operations,
		reassignmentOperations:     options.ReassignmentOperations,
	}
}
