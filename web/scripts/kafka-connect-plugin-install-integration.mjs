import { readFile } from "node:fs/promises";
import { basename } from "node:path";

import { openRootSmokePage } from "./focused-smoke-shell.mjs";

const timeoutMs = Number(process.env.KAFKAMENU_CONNECT_PLUGIN_TIMEOUT_MS ?? 720000);
const keepInstalled = process.env.KAFKAMENU_CONNECT_PLUGIN_KEEP === "true";
const archivePath = process.env.KAFKAMENU_CONNECT_PLUGIN_ZIP ?? "";
const explicitOwner = process.env.KAFKAMENU_CONNECT_PLUGIN_OWNER ?? "";
const explicitName = process.env.KAFKAMENU_CONNECT_PLUGIN_NAME ?? "";
const explicitVersion = process.env.KAFKAMENU_CONNECT_PLUGIN_VERSION ?? "";
const { browser, page } = await openRootSmokePage();

try {
    if (!archivePath) throw new Error("KAFKAMENU_CONNECT_PLUGIN_ZIP must point to an operator-provided ZIP archive");
    const coordinate = resolveCoordinate();
    const archive = await readFile(archivePath);
    const base = `/api/v1/kafka-connect/catalog/${encodeURIComponent(coordinate.owner)}/${encodeURIComponent(coordinate.name)}`;
    const preview = await uploadArchive(`${base}/install/preview?version=${encodeURIComponent(coordinate.version)}`, archive);
    const accepted = await api(`${base}/install/apply`, "POST", {
      version: coordinate.version,
      preview_token: preview.preview_token,
      confirmation: preview.confirmation,
    }, `plugin-install-${Date.now()}`);
    const installed = await waitForOperation(accepted.operation_id, timeoutMs);
    requireSuccessful(installed, "installation");
    await requireManagedComponent(coordinate, true);

    let removalStatus = "kept";
    if (!keepInstalled) {
      const removePreview = await api(`${base}/remove/preview`, "POST", { version: coordinate.version });
      const removal = await api(`${base}/remove/apply`, "POST", {
        version: coordinate.version,
        preview_token: removePreview.preview_token,
        confirmation: removePreview.confirmation,
      }, `plugin-remove-${Date.now()}`);
      const removed = await waitForOperation(removal.operation_id, timeoutMs);
      requireSuccessful(removed, "removal");
      await requireManagedComponent(coordinate, false);
      removalStatus = removed.status;
    }
    console.log(JSON.stringify({
      plugin: `${coordinate.owner}/${coordinate.name}`,
      version: coordinate.version,
      archive: basename(archivePath),
      archive_bytes: archive.length,
      install_status: installed.status,
      removal_status: removalStatus,
    }));
} finally {
  await browser.close();
}

function resolveCoordinate() {
  if (!explicitOwner || !explicitName || !explicitVersion) throw new Error("KAFKAMENU_CONNECT_PLUGIN_OWNER, NAME and VERSION are required for ZIP installation");
  return { owner: explicitOwner, name: explicitName, version: explicitVersion };
}

async function uploadArchive(path, archive) {
  const cookies = await page.context().cookies();
  const csrf = cookies.find((cookie) => cookie.name === "kafkamenu_csrf")?.value ?? "";
  const response = await page.request.post(new URL(path, page.url()).toString(), {
    data: archive,
    headers: { Accept: "application/json", "Content-Type": "application/zip", ...(csrf ? { "X-KafkaMenu-CSRF": csrf } : {}) },
    timeout: timeoutMs,
  });
  const text = await response.text();
  const payload = parsePayload(text);
  if (!response.ok()) throw new Error(`POST ${path}: HTTP ${response.status()} ${JSON.stringify(payload)}`);
  return payload;
}

async function requireManagedComponent(coordinate, expected) {
  const deadline = Date.now() + 30000;
  while (Date.now() < deadline) {
    const catalog = await api(`/api/v1/kafka-connect/catalog?filter=${encodeURIComponent(coordinate.name)}&page_size=100`, "GET");
    const present = catalog.plugins?.some((item) => item.owner === coordinate.owner && item.name === coordinate.name && item.installed_version === coordinate.version) ?? false;
    if (present === expected) return;
    await page.waitForTimeout(500);
  }
  throw new Error(`managed component ${coordinate.owner}/${coordinate.name}:${coordinate.version} presence did not become ${expected}`);
}

function requireSuccessful(operation, label) {
  if (!new Set(["succeeded", "reconciled"]).has(operation.status)) {
    throw new Error(`plugin ${label} ended with ${operation.status}: ${operation.error_message ?? "no safe error detail"}`);
  }
}

async function waitForOperation(id, maximumWaitMs) {
  const deadline = Date.now() + maximumWaitMs;
  const terminal = new Set(["succeeded", "reconciled", "failed", "partial", "outcome_unknown", "cancelled"]);
  while (Date.now() < deadline) {
    const listing = await api("/api/v1/operations?page_size=100", "GET");
    const operation = listing.operations?.find((item) => item.id === id);
    if (operation && terminal.has(operation.status)) return operation;
    await page.waitForTimeout(1000);
  }
  throw new Error(`plugin operation ${id} did not finish within ${maximumWaitMs} ms`);
}

async function api(path, method, body, idempotencyKey = "") {
  const result = await page.evaluate(async ({ path, method, body, idempotencyKey }) => {
    const csrfCookie = document.cookie.split(";").map((value) => value.trim()).find((value) => value.startsWith("kafkamenu_csrf="));
    const headers = { Accept: "application/json", "Content-Type": "application/json" };
    if (csrfCookie) headers["X-KafkaMenu-CSRF"] = decodeURIComponent(csrfCookie.slice("kafkamenu_csrf=".length));
    if (idempotencyKey) headers["Idempotency-Key"] = idempotencyKey;
    const response = await fetch(path, { method, headers, body: body === undefined ? undefined : JSON.stringify(body), cache: "no-store" });
    return { ok: response.ok, status: response.status, payload: parse(await response.text()) };
    function parse(text) { try { return text ? JSON.parse(text) : null; } catch { return { text }; } }
  }, { path, method, body, idempotencyKey });
  if (!result.ok) throw new Error(`${method} ${path}: HTTP ${result.status} ${JSON.stringify(result.payload)}`);
  return result.payload;
}

function parsePayload(text) {
  try { return text ? JSON.parse(text) : null; } catch { return { text }; }
}
