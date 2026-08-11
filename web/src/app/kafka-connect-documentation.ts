const allowedBlocks = new Set(["P", "UL", "OL", "LI", "PRE", "BR"]);
const allowedInline = new Set(["CODE", "STRONG", "B", "EM", "I"]);

export function appendConnectorDocumentation(target: HTMLElement, source: string): void {
  const value = source.trim();
  if (!value) return;
  const parsed = new DOMParser().parseFromString(value, "text/html");
  for (const child of [...parsed.body.childNodes]) appendSafeNode(target, child);
}

export function connectorDocumentationText(source: string): string {
  const value = source.trim();
  if (!value) return "";
  return new DOMParser().parseFromString(value, "text/html").body.textContent?.replace(/\s+/g, " ").trim() ?? "";
}

function appendSafeNode(parent: Node, source: Node): void {
  if (source.nodeType === Node.TEXT_NODE) {
    parent.appendChild(document.createTextNode(source.textContent ?? ""));
    return;
  }
  if (!(source instanceof HTMLElement)) return;
  const name = source.tagName;
  if (name === "A") {
    const link = document.createElement("a");
    const href = safeHTTPURL(source.getAttribute("href") ?? "");
    if (href) {
      link.href = href;
      link.target = "_blank";
      link.rel = "noopener noreferrer";
    }
    appendChildren(link, source);
    parent.appendChild(link);
    return;
  }
  if (allowedBlocks.has(name) || allowedInline.has(name)) {
    const element = document.createElement(name.toLowerCase());
    appendChildren(element, source);
    parent.appendChild(element);
    return;
  }
  appendChildren(parent, source);
}

function appendChildren(parent: Node, source: Node): void {
  for (const child of [...source.childNodes]) appendSafeNode(parent, child);
}

function safeHTTPURL(value: string): string {
  try {
    const url = new URL(value, document.baseURI);
    return url.protocol === "http:" || url.protocol === "https:" ? url.href : "";
  } catch {
    return "";
  }
}
