package httpapi

import "time"

type ACLsResponse struct {
	ServerTime    time.Time `json:"server_time"`
	ErrorMessage  string    `json:"error_message,omitempty"`
	ACLs          []ACLRow  `json:"acls"`
	Total         int       `json:"total"`
	NextPageToken string    `json:"next_page_token,omitempty"`
}
type ACLBindingRequest struct {
	ResourceType   string `json:"resource_type"`
	ResourceName   string `json:"resource_name"`
	PatternType    string `json:"pattern_type"`
	Principal      string `json:"principal"`
	Host           string `json:"host"`
	Operation      string `json:"operation"`
	PermissionType string `json:"permission_type"`
}
type CreateACLsRequest struct {
	Bindings []ACLBindingRequest `json:"bindings"`
}
type ACLDeletePreviewRequest struct {
	Binding ACLBindingRequest `json:"binding"`
}
type ACLDeleteApplyRequest struct {
	PreviewToken string `json:"preview_token"`
	Confirmation string `json:"confirmation"`
}
type ACLDeleteResponse struct {
	Result       OperationResponse `json:"result"`
	Matches      []ACLRow          `json:"matches"`
	Deleted      int               `json:"deleted"`
	PreviewToken string            `json:"preview_token,omitempty"`
	ExpiresAt    time.Time         `json:"expires_at,omitempty"`
}
type ACLRow struct {
	ResourceType   string `json:"resource_type"`
	ResourceName   string `json:"resource_name"`
	PatternType    string `json:"pattern_type"`
	Principal      string `json:"principal"`
	Host           string `json:"host"`
	Operation      string `json:"operation"`
	PermissionType string `json:"permission_type"`
}
type QuotasResponse struct {
	ServerTime    time.Time  `json:"server_time"`
	ErrorMessage  string     `json:"error_message,omitempty"`
	Quotas        []QuotaRow `json:"quotas"`
	Total         int        `json:"total"`
	NextPageToken string     `json:"next_page_token,omitempty"`
}
type QuotaRow struct {
	Entity     string                       `json:"entity"`
	Components []ClientQuotaEntityComponent `json:"components"`
	ConfigKey  string                       `json:"config_key"`
	Value      float64                      `json:"value"`
}
type ClientQuotaEntityComponent struct {
	Type  string `json:"type"`
	Match string `json:"match"`
	Name  string `json:"name,omitempty"`
}
type AlterClientQuotaRequest struct {
	Entity       []ClientQuotaEntityComponent `json:"entity"`
	ConfigKey    string                       `json:"config_key"`
	Value        float64                      `json:"value"`
	Remove       bool                         `json:"remove"`
	ValidateOnly bool                         `json:"validate_only"`
}
type SCRAMResponse struct {
	ServerTime    time.Time  `json:"server_time"`
	ErrorMessage  string     `json:"error_message,omitempty"`
	Credentials   []SCRAMRow `json:"credentials"`
	Total         int        `json:"total"`
	NextPageToken string     `json:"next_page_token,omitempty"`
}
type SCRAMRow struct {
	User         string `json:"user"`
	Mechanism    string `json:"mechanism"`
	Iterations   int32  `json:"iterations"`
	ErrorMessage string `json:"error_message,omitempty"`
}
type UpsertSCRAMCredentialRequest struct {
	User           string `json:"user"`
	Mechanism      string `json:"mechanism"`
	Iterations     int32  `json:"iterations"`
	PasswordBase64 string `json:"password_base64"`
}
type DeleteSCRAMCredentialRequest struct {
	User         string `json:"user"`
	Mechanism    string `json:"mechanism"`
	Confirmation string `json:"confirmation"`
}
type ReassignmentsResponse struct {
	ServerTime    time.Time         `json:"server_time"`
	ErrorMessage  string            `json:"error_message,omitempty"`
	Reassignments []ReassignmentRow `json:"reassignments"`
	Total         int               `json:"total"`
	NextPageToken string            `json:"next_page_token,omitempty"`
}
type ReassignmentRow struct {
	Topic             string    `json:"topic"`
	Partition         int32     `json:"partition"`
	Replicas          []int32   `json:"replicas"`
	AddingReplicas    []int32   `json:"adding_replicas"`
	RemovingReplicas  []int32   `json:"removing_replicas"`
	ProgressAvailable bool      `json:"progress_available"`
	ProgressPercent   int32     `json:"progress_percent"`
	CopiedBytes       int64     `json:"copied_bytes"`
	EstimatedBytes    int64     `json:"estimated_bytes"`
	ProgressUpdatedAt time.Time `json:"progress_updated_at,omitempty"`
}
type ReassignmentPreviewRequest struct {
	Topic   string                      `json:"topic"`
	Changes []ReassignmentChangeRequest `json:"changes"`
}
type ReassignmentChangeRequest struct {
	Partition      int32   `json:"partition"`
	TargetReplicas []int32 `json:"target_replicas"`
}
type ReassignmentPlanResponse struct {
	Topic        string                      `json:"topic"`
	Changes      []ReassignmentPlanChangeRow `json:"changes"`
	PreviewToken string                      `json:"preview_token"`
	ExpiresAt    time.Time                   `json:"expires_at"`
}
type ReassignmentPlanChangeRow struct {
	Partition        int32   `json:"partition"`
	CurrentReplicas  []int32 `json:"current_replicas"`
	TargetReplicas   []int32 `json:"target_replicas"`
	AddingReplicas   []int32 `json:"adding_replicas"`
	RemovingReplicas []int32 `json:"removing_replicas"`
}
type ReassignmentStartRequest struct {
	PreviewToken string `json:"preview_token"`
	ConfirmTopic string `json:"confirm_topic"`
}
type ReassignmentCancelRequest struct {
	Topic        string  `json:"topic"`
	Partitions   []int32 `json:"partitions"`
	Confirmation string  `json:"confirmation"`
}
type PreferredLeaderElectionRequest struct {
	Topic        string  `json:"topic"`
	Partitions   []int32 `json:"partitions"`
	Confirmation string  `json:"confirmation"`
}
