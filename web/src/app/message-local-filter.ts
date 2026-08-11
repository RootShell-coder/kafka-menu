import type { MessageRow } from "../api/types";

export function messageMatchesLocalSearch(message: MessageRow, query: string): boolean {
  const needle = query.trim().toLocaleLowerCase();
  if (!needle) return true;
  const values: (string | number | undefined)[] = [
    message.topic, message.partition, message.offset, message.timestamp, message.timestamp_type, message.compression,
    message.key_text, message.value_text, message.key_encoding_hint, message.value_encoding_hint,
    message.key_schema_id, message.value_schema_id, message.key_schema_type, message.value_schema_type,
  ];
  if (values.some((value) => value !== undefined && String(value).toLocaleLowerCase().includes(needle))) return true;
  if (decodedBase64(message.key_base64).toLocaleLowerCase().includes(needle) || decodedBase64(message.value_base64).toLocaleLowerCase().includes(needle)) return true;
  for (const header of message.headers ?? []) {
    if (header.key.toLocaleLowerCase().includes(needle) || (header.value_text ?? "").toLocaleLowerCase().includes(needle) || decodedBase64(header.value_base64).toLocaleLowerCase().includes(needle)) return true;
  }
  return [...(message.key_schema_versions ?? []), ...(message.value_schema_versions ?? [])]
    .some((item) => `${item.subject} ${item.version}`.toLocaleLowerCase().includes(needle));
}

function decodedBase64(value?: string): string {
  if (!value) return "";
  try {
    const binary = atob(value);
    const bytes = Uint8Array.from(binary, (character) => character.charCodeAt(0));
    return new TextDecoder("utf-8", { fatal: true }).decode(bytes);
  } catch {
    return "";
  }
}
