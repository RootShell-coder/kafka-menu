package access

import "sort"

type Capability string

const (
	CapabilityClusterView       Capability = "cluster.view"
	CapabilityClusterCreate     Capability = "cluster.create"
	CapabilityClusterUpdate     Capability = "cluster.update"
	CapabilityClusterDelete     Capability = "cluster.delete"
	CapabilityClusterReadConfig Capability = "cluster.read_config"
	CapabilityClusterImport     Capability = "cluster.import"

	CapabilityBrokerView               Capability = "broker.view"
	CapabilityBrokerAlterConfig        Capability = "broker.alter_config"
	CapabilityBrokerElectLeader        Capability = "broker.elect_leader"
	CapabilityBrokerElectUncleanLeader Capability = "broker.elect_unclean_leader"
	CapabilityClusterUpdateFeatures    Capability = "cluster.update_features"

	CapabilityTopicList             Capability = "topic.list"
	CapabilityTopicView             Capability = "topic.view"
	CapabilityTopicViewConfig       Capability = "topic.view_config"
	CapabilityTopicCreate           Capability = "topic.create"
	CapabilityTopicDelete           Capability = "topic.delete"
	CapabilityTopicAlterConfig      Capability = "topic.alter_config"
	CapabilityTopicManagePartitions Capability = "topic.manage_partitions"
	CapabilityTopicDeleteRecords    Capability = "topic.delete_records"

	CapabilityMessageRead    Capability = "message.read"
	CapabilityMessageMasking Capability = "message.masking.manage"
	CapabilityMessageUnmask  Capability = "message.unmask"
	CapabilityMessageProduce Capability = "message.produce"

	CapabilityConsumerGroupView         Capability = "consumer_group.view"
	CapabilityConsumerGroupOffsetReset  Capability = "consumer_group.offset_reset"
	CapabilityConsumerGroupDelete       Capability = "consumer_group.delete"
	CapabilityConsumerGroupRemoveMember Capability = "consumer_group.remove_member"

	CapabilityACLView   Capability = "acl.view"
	CapabilityACLCreate Capability = "acl.create"
	CapabilityACLDelete Capability = "acl.delete"

	CapabilitySCRAMView   Capability = "scram.view"
	CapabilitySCRAMUpdate Capability = "scram.update"
	CapabilitySCRAMDelete Capability = "scram.delete"

	CapabilityQuotaView   Capability = "quota.view"
	CapabilityQuotaUpdate Capability = "quota.update"
	CapabilityQuotaDelete Capability = "quota.delete"

	CapabilitySchemaRegistryRead                Capability = "schema_registry.read"
	CapabilitySchemaRegistryCreate              Capability = "schema_registry.create"
	CapabilitySchemaRegistryUpdateCompatibility Capability = "schema_registry.update_compatibility"
	CapabilitySchemaRegistryDeleteVersion       Capability = "schema_registry.delete_version"
	CapabilitySchemaRegistryDeleteSubject       Capability = "schema_registry.delete_subject"

	CapabilityKSQLDBMetadataRead Capability = "ksqldb.metadata_read"
	CapabilityKSQLDBPullQuery    Capability = "ksqldb.pull_query"
	CapabilityKSQLDBPushQuery    Capability = "ksqldb.push_query"
	CapabilityKSQLDBExecute      Capability = "ksqldb.execute"
	CapabilityKSQLDBTerminate    Capability = "ksqldb.terminate"

	// CapabilityKSQLDBRead is retained as a source-compatible alias. Stored
	// permissions are migrated from KSQLDB:READ to the granular actions.
	CapabilityKSQLDBRead = CapabilityKSQLDBMetadataRead

	CapabilityKafkaConnectRead          Capability = "kafka_connect.read"
	CapabilityKafkaConnectClusterRead   Capability = "kafka_connect.cluster.read"
	CapabilityKafkaConnectCreate        Capability = "kafka_connect.create"
	CapabilityKafkaConnectUpdate        Capability = "kafka_connect.update"
	CapabilityKafkaConnectDelete        Capability = "kafka_connect.delete"
	CapabilityKafkaConnectControlState  Capability = "kafka_connect.control_state"
	CapabilityKafkaConnectManageOffsets Capability = "kafka_connect.manage_offsets"
	CapabilityKafkaConnectInstallPlugin Capability = "kafka_connect.install_plugin"
	CapabilityKafkaConnectRemovePlugin  Capability = "kafka_connect.remove_plugin"

	CapabilityAuditView Capability = "audit.view"

	CapabilitySettingsView Capability = "settings.view"

	CapabilitySecretRead      Capability = "secret.read"
	CapabilitySecretCreate    Capability = "secret.create"
	CapabilitySecretUpdate    Capability = "secret.update"
	CapabilitySecretDelete    Capability = "secret.delete"
	CapabilityUserAdminRead   Capability = "user_admin.read"
	CapabilityUserAdminCreate Capability = "user_admin.create"
	CapabilityUserAdminUpdate Capability = "user_admin.update"
	CapabilityUserAdminDelete Capability = "user_admin.delete"
)

type CapabilityInfo struct {
	Capability              Capability
	Description             string
	RequiresWritableCluster bool
	Dangerous               bool
}

var capabilityCatalog = map[Capability]CapabilityInfo{
	CapabilityClusterView:              {Capability: CapabilityClusterView, Description: "View configured clusters"},
	CapabilityClusterCreate:            {Capability: CapabilityClusterCreate, Description: "Create configured clusters", Dangerous: true},
	CapabilityClusterUpdate:            {Capability: CapabilityClusterUpdate, Description: "Update configured clusters", Dangerous: true},
	CapabilityClusterDelete:            {Capability: CapabilityClusterDelete, Description: "Delete configured clusters", Dangerous: true},
	CapabilityClusterReadConfig:        {Capability: CapabilityClusterReadConfig, Description: "Export cluster configuration and view material references"},
	CapabilityClusterImport:            {Capability: CapabilityClusterImport, Description: "Import cluster configurations", Dangerous: true},
	CapabilityBrokerView:               {Capability: CapabilityBrokerView, Description: "View broker metadata"},
	CapabilityBrokerAlterConfig:        {Capability: CapabilityBrokerAlterConfig, Description: "Alter mutable broker configuration", RequiresWritableCluster: true, Dangerous: true},
	CapabilityBrokerElectLeader:        {Capability: CapabilityBrokerElectLeader, Description: "Elect preferred partition leaders", RequiresWritableCluster: true, Dangerous: true},
	CapabilityBrokerElectUncleanLeader: {Capability: CapabilityBrokerElectUncleanLeader, Description: "Elect unclean partition leaders with data-loss risk", RequiresWritableCluster: true, Dangerous: true},
	CapabilityClusterUpdateFeatures:    {Capability: CapabilityClusterUpdateFeatures, Description: "Update finalized Kafka cluster features", RequiresWritableCluster: true, Dangerous: true},

	CapabilityTopicList:             {Capability: CapabilityTopicList, Description: "List topics"},
	CapabilityTopicView:             {Capability: CapabilityTopicView, Description: "View topic details"},
	CapabilityTopicViewConfig:       {Capability: CapabilityTopicViewConfig, Description: "View topic configuration"},
	CapabilityTopicCreate:           {Capability: CapabilityTopicCreate, Description: "Create topics", RequiresWritableCluster: true, Dangerous: true},
	CapabilityTopicDelete:           {Capability: CapabilityTopicDelete, Description: "Delete topics", RequiresWritableCluster: true, Dangerous: true},
	CapabilityTopicAlterConfig:      {Capability: CapabilityTopicAlterConfig, Description: "Alter topic configuration", RequiresWritableCluster: true, Dangerous: true},
	CapabilityTopicManagePartitions: {Capability: CapabilityTopicManagePartitions, Description: "Manage topic partitions", RequiresWritableCluster: true, Dangerous: true},
	CapabilityTopicDeleteRecords:    {Capability: CapabilityTopicDeleteRecords, Description: "Delete topic records before selected offsets", RequiresWritableCluster: true, Dangerous: true},

	CapabilityMessageRead:    {Capability: CapabilityMessageRead, Description: "Read bounded masked message batches"},
	CapabilityMessageMasking: {Capability: CapabilityMessageMasking, Description: "Manage topic data masking policy", Dangerous: true},
	CapabilityMessageUnmask:  {Capability: CapabilityMessageUnmask, Description: "View unmasked topic key and value data", Dangerous: true},
	CapabilityMessageProduce: {Capability: CapabilityMessageProduce, Description: "Produce messages", RequiresWritableCluster: true, Dangerous: true},

	CapabilityConsumerGroupView:         {Capability: CapabilityConsumerGroupView, Description: "View consumer groups"},
	CapabilityConsumerGroupOffsetReset:  {Capability: CapabilityConsumerGroupOffsetReset, Description: "Reset consumer group offsets", RequiresWritableCluster: true, Dangerous: true},
	CapabilityConsumerGroupDelete:       {Capability: CapabilityConsumerGroupDelete, Description: "Delete consumer groups", RequiresWritableCluster: true, Dangerous: true},
	CapabilityConsumerGroupRemoveMember: {Capability: CapabilityConsumerGroupRemoveMember, Description: "Remove static consumer group members", RequiresWritableCluster: true, Dangerous: true},

	CapabilityACLView:   {Capability: CapabilityACLView, Description: "View Kafka ACLs"},
	CapabilityACLCreate: {Capability: CapabilityACLCreate, Description: "Create Kafka ACLs", RequiresWritableCluster: true, Dangerous: true},
	CapabilityACLDelete: {Capability: CapabilityACLDelete, Description: "Preview and delete matching Kafka ACLs", RequiresWritableCluster: true, Dangerous: true},

	CapabilitySCRAMView:   {Capability: CapabilitySCRAMView, Description: "View SCRAM credential metadata"},
	CapabilitySCRAMUpdate: {Capability: CapabilitySCRAMUpdate, Description: "Create or replace SCRAM credentials", RequiresWritableCluster: true, Dangerous: true},
	CapabilitySCRAMDelete: {Capability: CapabilitySCRAMDelete, Description: "Delete SCRAM credential mechanisms", RequiresWritableCluster: true, Dangerous: true},

	CapabilityQuotaView:   {Capability: CapabilityQuotaView, Description: "View client quotas"},
	CapabilityQuotaUpdate: {Capability: CapabilityQuotaUpdate, Description: "Create or update client quotas", RequiresWritableCluster: true, Dangerous: true},
	CapabilityQuotaDelete: {Capability: CapabilityQuotaDelete, Description: "Delete client quota entries", RequiresWritableCluster: true, Dangerous: true},

	CapabilitySchemaRegistryRead:                {Capability: CapabilitySchemaRegistryRead, Description: "Read Schema Registry subjects and schemas"},
	CapabilitySchemaRegistryCreate:              {Capability: CapabilitySchemaRegistryCreate, Description: "Register Schema Registry versions", RequiresWritableCluster: true, Dangerous: true},
	CapabilitySchemaRegistryUpdateCompatibility: {Capability: CapabilitySchemaRegistryUpdateCompatibility, Description: "Update Schema Registry compatibility", RequiresWritableCluster: true, Dangerous: true},
	CapabilitySchemaRegistryDeleteVersion:       {Capability: CapabilitySchemaRegistryDeleteVersion, Description: "Delete Schema Registry versions", RequiresWritableCluster: true, Dangerous: true},
	CapabilitySchemaRegistryDeleteSubject:       {Capability: CapabilitySchemaRegistryDeleteSubject, Description: "Delete Schema Registry subjects", RequiresWritableCluster: true, Dangerous: true},

	CapabilityKSQLDBMetadataRead:        {Capability: CapabilityKSQLDBMetadataRead, Description: "Read ksqlDB metadata and object details"},
	CapabilityKSQLDBPullQuery:           {Capability: CapabilityKSQLDBPullQuery, Description: "Run bounded ksqlDB pull queries"},
	CapabilityKSQLDBPushQuery:           {Capability: CapabilityKSQLDBPushQuery, Description: "Run cancellable ksqlDB push queries"},
	CapabilityKSQLDBExecute:             {Capability: CapabilityKSQLDBExecute, Description: "Execute ksqlDB DDL and DML statements", RequiresWritableCluster: true, Dangerous: true},
	CapabilityKSQLDBTerminate:           {Capability: CapabilityKSQLDBTerminate, Description: "Terminate persistent ksqlDB queries", RequiresWritableCluster: true, Dangerous: true},
	CapabilityKafkaConnectRead:          {Capability: CapabilityKafkaConnectRead, Description: "View Kafka Connect connectors, configurations and tasks"},
	CapabilityKafkaConnectClusterRead:   {Capability: CapabilityKafkaConnectClusterRead, Description: "View Kafka Connect worker and plugin metadata"},
	CapabilityKafkaConnectCreate:        {Capability: CapabilityKafkaConnectCreate, Description: "Create Kafka Connect connectors", RequiresWritableCluster: true, Dangerous: true},
	CapabilityKafkaConnectUpdate:        {Capability: CapabilityKafkaConnectUpdate, Description: "Validate and replace Kafka Connect connector configuration", RequiresWritableCluster: true, Dangerous: true},
	CapabilityKafkaConnectDelete:        {Capability: CapabilityKafkaConnectDelete, Description: "Delete Kafka Connect connectors", RequiresWritableCluster: true, Dangerous: true},
	CapabilityKafkaConnectControlState:  {Capability: CapabilityKafkaConnectControlState, Description: "Pause, resume, stop or restart Kafka Connect connectors and tasks", RequiresWritableCluster: true, Dangerous: true},
	CapabilityKafkaConnectManageOffsets: {Capability: CapabilityKafkaConnectManageOffsets, Description: "Preview, alter or reset stopped Kafka Connect connector offsets", RequiresWritableCluster: true, Dangerous: true},
	CapabilityKafkaConnectInstallPlugin: {Capability: CapabilityKafkaConnectInstallPlugin, Description: "Install or update a plugin on the selected Kafka Connect deployment", RequiresWritableCluster: true, Dangerous: true},
	CapabilityKafkaConnectRemovePlugin:  {Capability: CapabilityKafkaConnectRemovePlugin, Description: "Remove a managed plugin from the selected Kafka Connect deployment", RequiresWritableCluster: true, Dangerous: true},

	CapabilityAuditView:       {Capability: CapabilityAuditView, Description: "View audit events"},
	CapabilitySettingsView:    {Capability: CapabilitySettingsView, Description: "View application settings"},
	CapabilitySecretRead:      {Capability: CapabilitySecretRead, Description: "View connection material metadata"},
	CapabilitySecretCreate:    {Capability: CapabilitySecretCreate, Description: "Add write-only connection materials", Dangerous: true},
	CapabilitySecretUpdate:    {Capability: CapabilitySecretUpdate, Description: "Replace write-only connection materials", Dangerous: true},
	CapabilitySecretDelete:    {Capability: CapabilitySecretDelete, Description: "Delete unused connection materials", Dangerous: true},
	CapabilityUserAdminRead:   {Capability: CapabilityUserAdminRead, Description: "View users, roles and role sets"},
	CapabilityUserAdminCreate: {Capability: CapabilityUserAdminCreate, Description: "Create roles and role sets", Dangerous: true},
	CapabilityUserAdminUpdate: {Capability: CapabilityUserAdminUpdate, Description: "Update roles, role sets and user assignments", Dangerous: true},
	CapabilityUserAdminDelete: {Capability: CapabilityUserAdminDelete, Description: "Delete users, roles and role sets", Dangerous: true},
}

func CapabilityCatalog() []CapabilityInfo {
	capabilities := make([]CapabilityInfo, 0, len(capabilityCatalog))
	for _, info := range capabilityCatalog {
		capabilities = append(capabilities, info)
	}
	sort.Slice(capabilities, func(i, j int) bool {
		return capabilities[i].Capability < capabilities[j].Capability
	})
	return capabilities
}

func LookupCapability(capability Capability) (CapabilityInfo, bool) {
	info, ok := capabilityCatalog[capability]
	return info, ok
}

func IsKnownCapability(capability Capability) bool {
	_, ok := LookupCapability(capability)
	return ok
}

func allCatalogCapabilities() []Capability {
	infos := CapabilityCatalog()
	capabilities := make([]Capability, 0, len(infos))
	for _, info := range infos {
		capabilities = append(capabilities, info.Capability)
	}
	return capabilities
}
