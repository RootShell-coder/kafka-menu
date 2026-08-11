export type MessageDisplayMode = "auto" | "json-tree" | "pretty-json" | "raw" | "hex" | "base64";

export interface MessageRow {
  topic: string; partition: number; offset: number; timestamp: string; timestamp_type: string; compression: string;
  key_present?: boolean; value_present?: boolean; key_size?: number; value_size?: number;
  key_base64?: string; value_base64?: string; key_text?: string; value_text?: string;
  key_decode_error?: string; value_decode_error?: string;
  key_masked?: boolean; value_masked?: boolean;
  key_encoding_hint: string; value_encoding_hint: string;
  key_schema_id?: number; value_schema_id?: number;
  key_schema_type?: string; value_schema_type?: string;
  key_schema_versions?: MessageSchemaVersion[]; value_schema_versions?: MessageSchemaVersion[];
  key_schema_lookup_error?: string; value_schema_lookup_error?: string;
  headers?: MessageHeaderRow[]; truncated: boolean;
}
export interface MessageSchemaVersion { subject: string; version: number; }
export interface MessageHeaderRow {
  key: string; value_present?: boolean; value_size?: number;
  value_base64?: string; value_text?: string; decode_error?: string;
}

export interface MessagesResponse { server_time: string; error_message?: string; messages: MessageRow[]; total: number; }
export interface ProduceMessageHeader { key: string; value_base64?: string; }
export interface ProduceMessageRequest {
  topic: string; key_base64?: string; value_base64?: string; headers?: ProduceMessageHeader[];
  partition?: number; timestamp?: string;
}
export interface ProduceMessageResponse { result: OperationResponse; partition: number; offset: number; }
export interface ProducedMessageResult { partition: number; offset: number; }
export interface ProduceMessageBatchResponse { result: OperationResponse; messages: ProducedMessageResult[]; }
export interface ProduceSchemaSelection { subject: string; version: number; }
export interface ProducePreviewRecord {
  topic: string; partition?: number; key_bytes: number; value_bytes: number; header_count: number;
  key_schema_id?: number; value_schema_id?: number;
}
export interface ProducePreviewResponse { messages: ProduceMessageRequest[]; records: ProducePreviewRecord[]; }
import type { OperationResponse } from "./types";
