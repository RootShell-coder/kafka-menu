package grpcapi

import "time"

type PageRequest struct {
	PageSize  int
	PageToken string
	Filter    string
	Sort      string
	FieldMask []string
	Timeout   time.Duration
}

type PageResponse struct {
	NextPageToken string
	TotalSize     int64
}

type AccessPermission struct{ Resource, Action string }
type AccessRole struct {
	ID, Name, Description, Kind string
	ReadOnly                    bool
	DefinitionVersion           int
	ArchivedAt                  string
	Permissions                 []AccessPermission
}
type AccessRoleBinding struct {
	RoleID                            string
	ClusterPatterns, ResourcePatterns []string
}
type AccessGroup struct {
	ID, Name, Description, Kind string
	OwnerSource, OwnerID        string
	ReadOnly, LocalOnly         bool
	DefinitionVersion           int
	RoleBindings                []AccessRoleBinding
}
type AccessUser struct {
	PrincipalSource, PrincipalID, Username, Email string
	GroupIDs                                      []string
	CreatedAt, LastSeenAt                         time.Time
}
type ListRolesRequest struct{ Page PageRequest }
type ListRolesResponse struct {
	Roles []AccessRole
	Page  PageResponse
}
type UpsertRoleRequest struct{ Role AccessRole }
type DeleteRoleRequest struct{ ID string }
type ListAccessGroupsRequest struct{ Page PageRequest }
type ListAccessGroupsResponse struct {
	Groups []AccessGroup
	Page   PageResponse
}
type UpsertAccessGroupRequest struct{ Group AccessGroup }
type DeleteAccessGroupRequest struct{ ID string }
type ListAccessUsersRequest struct{ Page PageRequest }
type ListAccessUsersResponse struct {
	Users []AccessUser
	Page  PageResponse
}
type ReplaceUserGroupsRequest struct {
	PrincipalSource, PrincipalID string
	GroupIDs                     []string
}
type PreviewEffectiveAccessRequest struct {
	PrincipalSource, PrincipalID, ClusterID, Topic, ConsumerGroup, SchemaSubject, KSQLDBObject string
	ClusterReadOnly                                                                            bool
	Timeout                                                                                    time.Duration
}
type EffectivePermission struct {
	Capability, Resource, Action string
	Granted, Allowed             bool
	Code, Reason                 string
}
type PreviewEffectiveAccessResponse struct {
	GroupIDs    []string
	Permissions []EffectivePermission
}

type GetAccessRoleRequest struct {
	ID        string
	FieldMask []string
	Timeout   time.Duration
}
type GetAccessGroupRequest struct {
	ID        string
	FieldMask []string
	Timeout   time.Duration
}
type GetAccessUserRequest struct {
	PrincipalSource, PrincipalID string
	FieldMask                    []string
	Timeout                      time.Duration
}
type SimulateAccessRequest struct {
	PrincipalSource, PrincipalID string
	ClusterID, ResourceName      string
	Capability                   string
	ClusterReadOnly              bool
	Timeout                      time.Duration
}
type SimulateAccessResponse struct {
	Allowed, Granted             bool
	Code, Reason                 string
	Capability, Resource, Action string
}

type ClusterRef struct {
	ID string
}

type ReassignmentChange struct {
	Partition      int32
	TargetReplicas []int32
}
type ListReassignmentsRequest struct {
	Cluster ClusterRef
	Page    PageRequest
}
type ListReassignmentsResponse struct {
	Reassignments []PartitionReassignment
	Page          PageResponse
}
type PartitionReassignment struct {
	Topic                                      string
	Partition                                  int32
	Replicas, AddingReplicas, RemovingReplicas []int32
	ProgressAvailable                          bool
	ProgressPercent                            int32
	CopiedBytes, EstimatedBytes                int64
	ProgressUpdatedAt                          time.Time
}
type PreviewReassignmentRequest struct {
	Cluster ClusterRef
	Topic   string
	Changes []ReassignmentChange
}
type ReassignmentPlanChange struct {
	Partition                                                         int32
	CurrentReplicas, TargetReplicas, AddingReplicas, RemovingReplicas []int32
}
type ReassignmentPlan struct {
	Topic        string
	Changes      []ReassignmentPlanChange
	PreviewToken string
	ExpiresAt    time.Time
}
type StartReassignmentRequest struct {
	Cluster                                    ClusterRef
	PreviewToken, ConfirmTopic, IdempotencyKey string
}
type CancelReassignmentRequest struct {
	Cluster                      ClusterRef
	Topic                        string
	Partitions                   []int32
	Confirmation, IdempotencyKey string
}
type ElectPreferredLeadersRequest struct {
	Cluster                      ClusterRef
	Topic                        string
	Partitions                   []int32
	Confirmation, IdempotencyKey string
}
type ElectUncleanLeadersRequest struct {
	Cluster        ClusterRef
	Topic          string
	Partitions     []int32
	Confirmation   string
	IdempotencyKey string
}
type DurableOperation struct {
	ID, Operation, Status, ClusterID, ClusterName, PrincipalSource, PrincipalID string
	TargetJSON, ResultJSON, ErrorMessage                                        string
	CreatedAt, UpdatedAt                                                        time.Time
	Created                                                                     bool
}

type KerberosMaterial struct {
	ID             string
	Kind           string
	ReferenceCount int32
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

type ListKerberosMaterialsRequest struct{ Page PageRequest }
type ListKerberosMaterialsResponse struct {
	Materials []KerberosMaterial
	Page      PageResponse
}
type AddKerberosMaterialRequest struct {
	ID, Kind string
	Material []byte
}
type ReplaceKerberosMaterialRequest struct {
	ID       string
	Material []byte
}
type DeleteKerberosMaterialRequest struct{ ID string }
type ListOperationsRequest struct {
	Cluster ClusterRef
	Page    PageRequest
}
type ListOperationsResponse struct {
	Operations []DurableOperation
	Page       PageResponse
}
