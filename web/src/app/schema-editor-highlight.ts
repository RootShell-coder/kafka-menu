import { appendJSONSyntax } from "./json-syntax";

const protoPattern = /(\/\/[^\n]*|\/\*[\s\S]*?\*\/)|("(?:\\.|[^"\\])*")|\b(syntax|package|import|option|message|enum|service|rpc|returns|repeated|optional|required|oneof|map|reserved|extensions|extend|public|weak|to|max)\b|\b(string|bytes|bool|double|float|int32|int64|uint32|uint64|sint32|sint64|fixed32|fixed64|sfixed32|sfixed64)\b|\b\d+(?:\.\d+)?\b/g;

export function renderSchemaHighlight(target: HTMLElement, source: string, type: string): void {
  target.replaceChildren();
  if (type !== "PROTOBUF") {
    appendJSONSyntax(target, source);
    return;
  }
  let cursor = 0;
  for (const match of source.matchAll(protoPattern)) {
    const index = match.index ?? 0;
    target.append(document.createTextNode(source.slice(cursor, index)));
    const token = document.createElement("span"); token.textContent = match[0];
    token.className = match[1] ? "schema-comment" : match[2] ? "json-string" : match[3] || match[4] ? "schema-keyword" : "json-number";
    target.append(token); cursor = index + match[0].length;
  }
  target.append(document.createTextNode(source.slice(cursor)));
}

export function formatSchemaSource(source: string, type: string): string {
  if (type !== "PROTOBUF") return JSON.stringify(JSON.parse(source), null, 2);
  let indent = 0;
  return source.split("\n").map((line) => {
    const value = line.trim();
    if (value.startsWith("}")) indent = Math.max(0, indent - 1);
    const formatted = `${"  ".repeat(indent)}${value}`;
    if (value.endsWith("{")) indent++;
    return formatted;
  }).join("\n").trim();
}
