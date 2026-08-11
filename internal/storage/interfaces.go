package storage

import "context"

type ClusterRepository interface {
	UpsertCluster(context.Context, Cluster) error
	SaveClusterWithSecret(context.Context, Cluster, *KafkaSecret) error
	DeleteClusterWithLocalSecret(context.Context, Cluster) error
	ListClusters(context.Context) ([]Cluster, error)
	GetCluster(context.Context, string) (Cluster, error)
	DeleteCluster(context.Context, string) error
}

type AuditedClusterMutationRepository interface {
	UpsertClusterWithAudit(context.Context, Cluster, AuditEvent) error
	SaveClusterConfigurationWithAudit(context.Context, Cluster, ClusterTLSMaterials, *KafkaSecret, AuditEvent) error
	DeleteClusterWithAudit(context.Context, string, AuditEvent) error
	ImportClusterSettingsWithAudit(context.Context, []ClusterExport, AuditEvent) error
}

type KafkaSecretRepository interface {
	UpsertKafkaSecret(context.Context, KafkaSecret) error
	GetKafkaSecret(context.Context, string) (KafkaSecret, error)
	DeleteKafkaSecret(context.Context, string) error
	GetClusterTLSMaterials(context.Context, string) (ClusterTLSMaterials, error)
}

type CertificateMaterialRepository interface {
	CreateCertificateMaterial(context.Context, CertificateMaterial) error
	GetCertificateMaterial(context.Context, string) (CertificateMaterial, error)
	ListCertificateMaterials(context.Context) ([]CertificateMaterial, error)
	TouchCertificateMaterial(context.Context, string) error
	DeleteCertificateMaterial(context.Context, string) error
	CreateCertificateMaterialWithAudit(context.Context, CertificateMaterial, AuditEvent) error
	TouchCertificateMaterialWithAudit(context.Context, string, AuditEvent) error
	DeleteCertificateMaterialWithAudit(context.Context, string, AuditEvent) error
	ListClustersUsingCertificate(context.Context, string) ([]Cluster, error)
}

type SessionClusterSelectionRepository interface {
	GetSessionCluster(context.Context, string, string) (Cluster, error)
	SelectSessionClusterWithAudit(context.Context, string, string, AuditEvent) error
	ClearSessionCluster(context.Context, string) error
}

type PlatformEndpointRepository interface {
	ListPlatformEndpoints(context.Context, string, PlatformEndpointKind) ([]PlatformEndpoint, error)
	GetPlatformEndpoint(context.Context, string) (PlatformEndpoint, error)
	UpsertPlatformEndpoint(context.Context, PlatformEndpoint) error
	DeletePlatformEndpoint(context.Context, string) error
	UpdatePlatformEndpointHealth(context.Context, string, bool, string) error
	GetSessionPlatformEndpoint(context.Context, string, string, PlatformEndpointKind) (PlatformEndpoint, error)
	GetDefaultPlatformEndpoint(context.Context, string, PlatformEndpointKind) (PlatformEndpoint, error)
	SelectSessionPlatformEndpointWithAudit(context.Context, string, string, PlatformEndpointKind, string, AuditEvent) error
	GetPlatformCredential(context.Context, string) (PlatformCredential, error)
	SavePlatformEndpointWithAudit(context.Context, PlatformEndpoint, *PlatformCredential, bool, AuditEvent) error
	DeletePlatformEndpointWithAudit(context.Context, string, AuditEvent) error
}

type ClusterUserAssignmentRepository interface {
	AssignClusterUser(context.Context, ClusterUserAssignment) error
	ListClusterUserAssignments(context.Context, string) ([]ClusterUserAssignment, error)
	DeleteClusterUserAssignment(context.Context, string, string, string) error
	AssignClusterUserWithAudit(context.Context, ClusterUserAssignment, AuditEvent) error
	DeleteClusterUserAssignmentWithAudit(context.Context, string, string, string, AuditEvent) error
}

type AuditRepository interface {
	RecordAuditEvent(context.Context, AuditEvent) (int64, error)
	ListAuditEvents(context.Context, int) ([]AuditEvent, error)
}

type OperationRepository interface {
	CreateOperation(context.Context, OperationRecord) (OperationRecord, bool, error)
	GetOperation(context.Context, string) (OperationRecord, error)
	GetOperationByIdempotencyKey(context.Context, string, string, string, string, string) (OperationRecord, error)
	ListOperations(context.Context, string, string, string, int) ([]OperationRecord, error)
	ListOperationsPage(context.Context, OperationListRequest) (OperationPage, error)
	ListRecoverableOperations(context.Context, int) ([]OperationRecord, error)
	UpdateOperation(context.Context, string, OperationStatus, string, string) (OperationRecord, error)
}

type SettingsRepository interface {
	SetSetting(context.Context, string, string) error
	SetSettingWithAudit(context.Context, string, string, AuditEvent) error
	GetSetting(context.Context, string) (string, error)
}

type ClusterExportRepository interface {
	ExportClusterSettings(context.Context) ([]ClusterExport, error)
	ImportClusterSettings(context.Context, []ClusterExport) error
}

type AccessGroupRepository interface {
	UpsertAccessGroup(context.Context, AccessGroup) error
	ListAccessGroups(context.Context) ([]AccessGroup, error)
	GetAccessGroup(context.Context, string) (AccessGroup, error)
	DeleteAccessGroup(context.Context, string) error
	ListUserGroupAssignments(context.Context) ([]UserGroupAssignment, error)
	ListUserGroupAssignmentsForPrincipal(context.Context, string, string) ([]UserGroupAssignment, error)
	UpsertIdentityPrincipal(context.Context, IdentityPrincipal) error
	GetIdentityPrincipal(context.Context, string, string) (IdentityPrincipal, error)
	ListIdentityPrincipals(context.Context) ([]IdentityPrincipal, error)
}

type AccessRoleRepository interface {
	UpsertAccessRole(context.Context, AccessRole) error
	ListAccessRoles(context.Context) ([]AccessRole, error)
	GetAccessRole(context.Context, string) (AccessRole, error)
	DeleteAccessRole(context.Context, string) error
	GetAccessRoleUsage(context.Context, string) (AccessRoleUsage, error)
}

type AccessDefinitionHistoryRepository interface {
	ListAccessRoleVersions(context.Context, string) ([]AccessRoleVersion, error)
	ListAccessGroupVersions(context.Context, string) ([]AccessGroupVersion, error)
}

type AuditedAccessMutationRepository interface {
	UpsertAccessGroupWithAudit(context.Context, AccessGroup, AuditEvent) error
	DeleteAccessGroupWithAudit(context.Context, string, AuditEvent) error
	ReplaceUserGroupAssignmentsWithAudit(context.Context, string, string, []string, AuditEvent) error
	UpsertAccessRoleWithAudit(context.Context, AccessRole, AuditEvent) error
	DeleteAccessRoleWithAudit(context.Context, string, AuditEvent) error
	ArchiveAccessRoleWithAudit(context.Context, string, AuditEvent) error
	RestoreAccessRoleVersionWithAudit(context.Context, string, int, AuditEvent) error
	RestoreAccessGroupVersionWithAudit(context.Context, string, int, AuditEvent) error
}

type AuditedIdentityPrincipalRepository interface {
	DeleteIdentityPrincipalWithAudit(context.Context, string, string, AuditEvent) error
}

type Repositories interface {
	ClusterRepository
	KafkaSecretRepository
	CertificateMaterialRepository
	SessionClusterSelectionRepository
	PlatformEndpointRepository
	ClusterUserAssignmentRepository
	AuditRepository
	OperationRepository
	SettingsRepository
	ClusterExportRepository
	AccessGroupRepository
	AccessRoleRepository
	AccessDefinitionHistoryRepository
	AuditedClusterMutationRepository
	AuditedAccessMutationRepository
}

var _ Repositories = (*Store)(nil)
