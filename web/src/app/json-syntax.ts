// Builds syntax spans with text nodes only. Callers may pass untrusted payloads;
// no fragment is interpreted as HTML.
export function appendJSONSyntax(target: HTMLElement, formatted: string): void {
  const pattern = /("(?:\\u[0-9a-fA-F]{4}|\\[^u]|[^\\"])*"\s*:)|("(?:\\u[0-9a-fA-F]{4}|\\[^u]|[^\\"])*")|\b(true|false)\b|\bnull\b|-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?/g;
  let cursor = 0;
  for (const match of formatted.matchAll(pattern)) {
    const index = match.index ?? 0;
    target.append(document.createTextNode(formatted.slice(cursor, index)));
    const token = document.createElement("span");
    token.textContent = match[0];
    token.className = match[1] ? "json-key" : match[2] ? "json-string" : match[3] ? "json-boolean" : match[0] === "null" ? "json-null" : "json-number";
    target.append(token);
    cursor = index + match[0].length;
  }
  target.append(document.createTextNode(formatted.slice(cursor)));
}

export function appendFormattedJSON(target: HTMLElement, formatted: string): boolean {
  try {
    JSON.parse(formatted);
  } catch {
    target.textContent = formatted;
    return false;
  }
  appendJSONSyntax(target, formatted);
  return true;
}

export function appendJSONDetail(list: HTMLDListElement, label: string, source: string): void {
  const term = document.createElement("dt"); term.textContent = label;
  const description = document.createElement("dd"); description.className = "json-detail";
  const pre = document.createElement("pre");
  try {
    appendJSONSyntax(pre, JSON.stringify(JSON.parse(source), null, 2));
  } catch {
    pre.textContent = source || "-";
  }
  description.append(pre); list.append(term, description);
}
