export interface AuditEventRow {
  id: number;
  time: string;
  cluster: string;
  operation: string;
  target: string;
  result: string;
  principal?: string;
  principal_source?: string;
  principal_id?: string;
  principal_username?: string;
  principal_email?: string;
  session_id?: string;
  request_id?: string;
  remote_address?: string;
  effective_group_id?: string;
  capability?: string;
  decision_code?: string;
  decision_reason?: string;
  error_message?: string;
}

export interface AuditListResponse {
  server_time: string;
  events: AuditEventRow[];
  total: number;
  next_page_token?: string;
}
