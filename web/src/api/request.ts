import { recordRequestMetric, recordResourceError } from "../app/client-observability";

export async function loadJSON<T>(url: string, signal?: AbortSignal, init?: RequestInit): Promise<T> {
  const response = await sendRequest(url, signal, init);
  const payload = await response.json() as T;
  if (payload && typeof payload === "object" && "error_message" in payload && payload.error_message) recordResourceError(url);
  return payload;
}

export async function sendRequest(url: string, signal?: AbortSignal, init?: RequestInit): Promise<Response> {
  const startedAt = performance.now();
  let ok = false;
  const headers = new Headers(init?.headers);
  headers.set("Accept", "application/json");
  if (init?.body && !headers.has("Content-Type")) headers.set("Content-Type", "application/json");
  const csrf = csrfToken();
  if (csrf && isUnsafeMethod(init?.method)) headers.set("X-KafkaMenu-CSRF", csrf);
  try {
    const response = await fetch(url, {...init, headers, cache: "no-store", signal});
    if (!response.ok) {
      let message = `${url} failed: ${response.status}`;
      try {
        const body = await response.json() as {error?: {message?: string}};
        if (body.error?.message) message = body.error.message;
      } catch {
        // Keep the status-based fallback for non-JSON proxy errors.
      }
      throw new Error(message);
    }
    ok = true;
    return response;
  } finally {
    recordRequestMetric(url, startedAt, ok);
  }
}

export function uploadJSON<T>(url: string, body: Blob, signal?: AbortSignal, onProgress?: (loaded: number, total: number | null) => void): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const xhr = new XMLHttpRequest();
    const abort = () => xhr.abort();
    xhr.open("POST", url);
    xhr.setRequestHeader("Accept", "application/json");
    xhr.setRequestHeader("Content-Type", "application/zip");
    const csrf = csrfToken();
    if (csrf) xhr.setRequestHeader("X-KafkaMenu-CSRF", csrf);
    xhr.upload.onprogress = (event) => onProgress?.(event.loaded, event.lengthComputable ? event.total : null);
    xhr.onload = () => {
      signal?.removeEventListener("abort", abort);
      const payload = parseJSON(xhr.responseText);
      if (xhr.status >= 200 && xhr.status < 300) {
        resolve(payload as T);
        return;
      }
      const message = (payload as { error?: { message?: string } } | null)?.error?.message ?? `${url} failed: ${xhr.status}`;
      reject(new Error(message));
    };
    xhr.onerror = () => { signal?.removeEventListener("abort", abort); reject(new Error("Network error while uploading the plugin archive")); };
    xhr.onabort = () => { signal?.removeEventListener("abort", abort); reject(new DOMException("Plugin upload cancelled", "AbortError")); };
    if (signal?.aborted) {
      reject(new DOMException("Plugin upload cancelled", "AbortError"));
      return;
    }
    signal?.addEventListener("abort", abort, { once: true });
    xhr.send(body);
  });
}

function isUnsafeMethod(method: string | undefined): boolean {
  const normalized = (method ?? "GET").toUpperCase();
  return normalized !== "GET" && normalized !== "HEAD" && normalized !== "OPTIONS";
}

function csrfToken(): string {
  const prefix = "kafkamenu_csrf=";
  for (const cookie of document.cookie.split(";")) {
    const item = cookie.trim();
    if (item.startsWith(prefix)) return decodeURIComponent(item.slice(prefix.length));
  }
  return "";
}

function parseJSON(text: string): unknown {
  try {
    return text ? JSON.parse(text) : null;
  } catch {
    return null;
  }
}
