import { chromium } from "playwright-core";

const baseURL = process.env.KAFKAMENU_WEBUI_URL ?? "http://127.0.0.1:18080";
const rootPassword = process.env.KAFKAMENU_ROOT_PASSWORD;
const edgePath = process.env.EDGE_PATH ?? "C:\\Program Files (x86)\\Microsoft\\Edge\\Application\\msedge.exe";
const temporaryClusterID = "session-invalidation-smoke";

if (!rootPassword) throw new Error("KAFKAMENU_ROOT_PASSWORD is required");

const browser = await chromium.launch({ executablePath: edgePath, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 900 } });
let temporaryClusterCreated = false;

try {
  await page.goto(baseURL, { waitUntil: "networkidle" });
  const rootLogin = page.locator("#root-login-button");
  if (await rootLogin.isVisible()) {
    await rootLogin.click();
    await page.locator("#root-password").fill(rootPassword);
    await page.locator("#root-login-form button[type=submit]").click();
    await page.locator("#identity-name").filter({ hasText: "root" }).waitFor();
  }
  await page.locator("#navigation .nav-button").first().waitFor({ timeout: 60000 });
  await page.locator("#server-time").filter({ hasText: "Metadata: live" }).waitFor({ timeout: 60000 });

  const initial = await api(page, "/api/v1/clusters");
  const original = initial.clusters.find((cluster) => cluster.active);
  if (!original) throw new Error("active cluster is missing");
  const rootSession = await api(page, "/api/v1/root/session");
  const expiresInSeconds = Math.round((Date.parse(rootSession.expires_at) - Date.now()) / 1000);

  const existing = initial.clusters.find((cluster) => cluster.id === temporaryClusterID);
  if (existing) {
    if (existing.active) await api(page, `/api/v1/clusters/${encodeURIComponent(original.id)}/select`, { method: "POST" });
    await api(page, `/api/v1/clusters/${encodeURIComponent(temporaryClusterID)}`, { method: "DELETE" });
  }

  await api(page, "/api/v1/clusters", {
    method: "POST",
    body: {
      id: temporaryClusterID,
      name: "Session Invalidation Smoke",
      bootstrap_servers: original.bootstrap_servers,
      tls_enabled: false,
      sasl_mechanism: "",
      description: "Temporary live SSE invalidation smoke",
      readonly: true,
      enabled: true,
      tls_materials: { ca_ref: "", client_cert_ref: "", client_key_ref: "" },
    },
  });
  temporaryClusterCreated = true;

  const selected = await mutateAndWaitForInvalidation(page, `/api/v1/clusters/${temporaryClusterID}/select`, "POST");
  await waitForClusterContext(page, "Session Invalidation Smoke");

  const restored = await mutateAndWaitForInvalidation(page, `/api/v1/clusters/${encodeURIComponent(original.id)}/select`, "POST");
  await waitForClusterContext(page, original.name);
  await api(page, `/api/v1/clusters/${temporaryClusterID}`, { method: "DELETE" });
  temporaryClusterCreated = false;

  const logout = await mutateAndWaitForInvalidation(page, "/api/v1/root/session", "DELETE");
  await page.locator("#root-login-button").waitFor();

  const report = {
    baseURL,
    originalCluster: original.id,
    rootSessionExpiresInSeconds: expiresInSeconds,
    selectInvalidation: selected.reason,
    restoreInvalidation: restored.reason,
    logoutInvalidation: logout.reason,
    cleanupComplete: true,
  };
  console.log(JSON.stringify(report, null, 2));
  if (selected.reason !== "selection_changed" || restored.reason !== "selection_changed" || logout.reason !== "session_ended") {
    process.exitCode = 1;
  }
} finally {
  if (temporaryClusterCreated) {
    try {
      const clusters = await api(page, "/api/v1/clusters");
      const original = clusters.clusters.find((cluster) => cluster.id !== temporaryClusterID && cluster.enabled);
      if (original) await api(page, `/api/v1/clusters/${encodeURIComponent(original.id)}/select`, { method: "POST" });
      await api(page, `/api/v1/clusters/${temporaryClusterID}`, { method: "DELETE" });
    } catch {}
  }
  await browser.close();
}

async function waitForClusterContext(page, name) {
  try {
    await page.locator("#context-cluster").filter({ hasText: name }).waitFor();
  } catch (error) {
    const diagnostic = await page.evaluate(() => ({
      context: document.querySelector("#context-cluster")?.textContent?.trim(),
      status: document.querySelector("#status-text")?.textContent?.trim(),
      serverTime: document.querySelector("#server-time")?.textContent?.trim(),
    }));
    throw new Error(`cluster context did not become ${JSON.stringify(name)}: ${JSON.stringify(diagnostic)}: ${error}`);
  }
}

async function api(page, path, options = {}) {
  return page.evaluate(async ({ path, options }) => {
    const csrf = document.cookie.split("; ").find((cookie) => cookie.startsWith("kafkamenu_csrf="))?.split("=")[1];
    const headers = { Accept: "application/json" };
    if (options.method && options.method !== "GET") headers["X-KafkaMenu-CSRF"] = decodeURIComponent(csrf ?? "");
    if (options.body !== undefined) headers["Content-Type"] = "application/json";
    const response = await fetch(path, {
      method: options.method ?? "GET",
      headers,
      body: options.body === undefined ? undefined : JSON.stringify(options.body),
    });
    const text = await response.text();
    if (!response.ok) throw new Error(`${options.method ?? "GET"} ${path}: ${response.status} ${text}`);
    return text ? JSON.parse(text) : null;
  }, { path, options });
}

async function mutateAndWaitForInvalidation(page, path, method) {
  return page.evaluate(async ({ path, method }) => {
    const invalidated = new Promise((resolve, reject) => {
      const timeout = setTimeout(() => reject(new Error("invalidation event timeout")), 10000);
      window.addEventListener("kafkamenu:session-context-invalidated", (event) => {
        clearTimeout(timeout);
        resolve(event.detail);
      }, { once: true });
    });
    const csrf = document.cookie.split("; ").find((cookie) => cookie.startsWith("kafkamenu_csrf="))?.split("=")[1];
    const response = await fetch(path, { method, headers: { "X-KafkaMenu-CSRF": decodeURIComponent(csrf ?? "") } });
    if (!response.ok) throw new Error(`${method} ${path}: ${response.status} ${await response.text()}`);
    return invalidated;
  }, { path, method });
}
