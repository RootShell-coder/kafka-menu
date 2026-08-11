package grpcapi

type Overview struct {
	ClusterName        string
	ControllerID       int32
	BrokerCount        int32
	TopicCount         int32
	PartitionCount     int32
	ConsumerGroupCount int32
	ReadOnly           bool
}

type ListTopicsRequest struct {
	Cluster ClusterRef
	Page    PageRequest
}

type ListTopicsResponse struct {
	Topics          []Topic
	Page            PageResponse
	SnapshotVersion string
}

type Topic struct {
	Name              string
	Partitions        int32
	ReplicationFactor int32
	Internal          bool
	CleanupPolicy     string
	Retention         string
}

type WatchMetadataRequest struct {
	Cluster              ClusterRef
	Resources            []string
	AfterSnapshotVersion string
}

type MetadataSnapshot struct {
	SnapshotVersion  string
	ChangedResources []string
	Overview         Overview
	Topics           []Topic
}

type ListAuditEventsRequest struct {
	Page      PageRequest
	ClusterID string
	Operation string
	Principal string
}

type ListAuditEventsResponse struct {
	Events []AuditEvent
	Page   PageResponse
}

type AuditEvent struct {
	ID                int64
	Timestamp         string
	Principal         string
	PrincipalSource   string
	PrincipalID       string
	PrincipalUsername string
	PrincipalEmail    string
	SessionID         string
	RequestID         string
	RemoteAddress     string
	EffectiveGroupID  string
	Capability        string
	DecisionCode      string
	DecisionReason    string
	ClusterID         string
	ClusterName       string
	Operation         string
	TargetType        string
	TargetName        string
	Success           bool
	ErrorMessage      string
}
