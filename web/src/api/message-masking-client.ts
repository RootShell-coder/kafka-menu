import { loadJSON } from "./request";

export type MessageMaskingMode = "none" | "json_show_by_default" | "json_mask_by_default";

export interface MessageMaskingRule {
  description: string;
  topic_pattern: string;
  json_paths: string[];
}

export interface MessageMaskingConfig {
  mode: MessageMaskingMode;
  replacement: string;
  rules: MessageMaskingRule[];
}

export interface MessageMaskingResponse {
  server_time: string;
  config: MessageMaskingConfig;
  confirmation: string;
}

export function loadMessageMasking(signal?: AbortSignal): Promise<MessageMaskingResponse> {
  return loadJSON<MessageMaskingResponse>("/api/v1/message-masking", signal);
}

export function updateMessageMasking(config: MessageMaskingConfig, confirmation: string, signal?: AbortSignal): Promise<MessageMaskingResponse> {
  return loadJSON<MessageMaskingResponse>("/api/v1/message-masking", signal, {
    method: "PUT",
    body: JSON.stringify({ config, confirmation }),
  });
}
