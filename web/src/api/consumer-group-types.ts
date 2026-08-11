export interface ConsumerGroupRow { group_id: string; state: string; protocol_type: string; protocol: string; members: number; lag_available: boolean; lag_stale?: boolean; offset_count: number; total_lag: number; coordinator_id?: number; coordinator_address?: string; member_details?: ConsumerGroupMemberRow[]; members_truncated?: boolean; }
export interface ConsumerGroupMemberRow { member_id: string; group_instance_id?: string; client_id: string; client_host: string; assignments: ConsumerGroupAssignmentRow[]; }
export interface ConsumerGroupAssignmentRow { topic: string; partitions: number[]; }
export interface ConsumerGroupDetailResponse { server_time: string; error_message?: string; group: ConsumerGroupRow; }
export interface GroupOffsetRow { group_id: string; topic: string; partition: number; current: number; log_end: number; lag: number; metadata?: string; error_message?: string; }
export interface ConsumerOffsetResetRequest { topic: string; partitions: number[]; mode: "earliest" | "latest" | "offset" | "timestamp"; offset: number; timestamp: string; }
export interface ConsumerOffsetResetRow { topic: string; partition: number; current: number; log_end: number; new_offset: number; timestamp?: string; }
export interface ConsumerOffsetResetPreviewResponse { group_id: string; mode: string; offsets: ConsumerOffsetResetRow[]; preview_token: string; expires_at: string; confirmation: string; }
export interface ConsumerOffsetDeletePreviewResponse { group_id: string; topic: string; partition: number; current: number; log_end: number; lag: number; preview_token: string; expires_at: string; confirmation: string; }
