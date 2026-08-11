package httpapi

import "time"

type ConsumerGroupsResponse struct {
	ServerTime    time.Time          `json:"server_time"`
	ErrorMessage  string             `json:"error_message,omitempty"`
	LagError      string             `json:"lag_error,omitempty"`
	Groups        []ConsumerGroupRow `json:"groups"`
	Total         int                `json:"total"`
	NextPageToken string             `json:"next_page_token,omitempty"`
}

type GroupOffsetsResponse struct {
	ServerTime    time.Time        `json:"server_time"`
	ErrorMessage  string           `json:"error_message,omitempty"`
	Offsets       []GroupOffsetRow `json:"offsets"`
	Total         int              `json:"total"`
	NextPageToken string           `json:"next_page_token,omitempty"`
}

type ConsumerOffsetResetRequest struct {
	Topic      string    `json:"topic"`
	Partitions []int32   `json:"partitions"`
	Mode       string    `json:"mode"`
	Offset     int64     `json:"offset"`
	Timestamp  time.Time `json:"timestamp"`
}

type ConsumerOffsetResetPreviewResponse struct {
	GroupID      string                   `json:"group_id"`
	Mode         string                   `json:"mode"`
	Offsets      []ConsumerOffsetResetRow `json:"offsets"`
	PreviewToken string                   `json:"preview_token"`
	ExpiresAt    time.Time                `json:"expires_at"`
	Confirmation string                   `json:"confirmation"`
}

type ConsumerOffsetResetRow struct {
	Topic     string    `json:"topic"`
	Partition int32     `json:"partition"`
	Current   int64     `json:"current"`
	LogEnd    int64     `json:"log_end"`
	NewOffset int64     `json:"new_offset"`
	Timestamp time.Time `json:"timestamp,omitempty"`
}

type ConsumerMutationApplyRequest struct {
	PreviewToken string `json:"preview_token"`
	Confirmation string `json:"confirmation"`
}

type ConsumerOffsetDeleteRequest struct {
	Topic        string `json:"topic"`
	Partition    int32  `json:"partition"`
	Confirmation string `json:"confirmation"`
}

type ConsumerOffsetDeletePreviewResponse struct {
	GroupID      string    `json:"group_id"`
	Topic        string    `json:"topic"`
	Partition    int32     `json:"partition"`
	Current      int64     `json:"current"`
	LogEnd       int64     `json:"log_end"`
	Lag          int64     `json:"lag"`
	PreviewToken string    `json:"preview_token"`
	ExpiresAt    time.Time `json:"expires_at"`
	Confirmation string    `json:"confirmation"`
}

type ConsumerGroupDeleteRequest struct {
	Confirmation string `json:"confirmation"`
}

type ConsumerRemoveMembersRequest struct {
	GroupInstanceIDs []string `json:"group_instance_ids"`
	Confirmation     string   `json:"confirmation"`
}

type ConsumerGroupDetailResponse struct {
	ServerTime   time.Time              `json:"server_time"`
	ErrorMessage string                 `json:"error_message,omitempty"`
	Group        ConsumerGroupDetailRow `json:"group"`
}

type ConsumerGroupDetailRow struct {
	ConsumerGroupRow
	CoordinatorID      int32                    `json:"coordinator_id"`
	CoordinatorAddress string                   `json:"coordinator_address"`
	MemberDetails      []ConsumerGroupMemberRow `json:"member_details"`
	MembersTruncated   bool                     `json:"members_truncated"`
}

type ConsumerGroupMemberRow struct {
	MemberID        string                       `json:"member_id"`
	GroupInstanceID string                       `json:"group_instance_id,omitempty"`
	ClientID        string                       `json:"client_id"`
	ClientHost      string                       `json:"client_host"`
	Assignments     []ConsumerGroupAssignmentRow `json:"assignments"`
}

type ConsumerGroupAssignmentRow struct {
	Topic      string  `json:"topic"`
	Partitions []int32 `json:"partitions"`
}
