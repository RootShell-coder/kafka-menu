import { chromium } from "playwright-core";

const baseURL = process.env.KAFKAMENU_WEBUI_URL ?? "http://127.0.0.1:18080";
const rootPassword = process.env.KAFKAMENU_ROOT_PASSWORD;
const edgePath = process.env.EDGE_PATH ?? "C:\\Program Files (x86)\\Microsoft\\Edge\\Application\\msedge.exe";
const timeout = Number(process.env.KAFKAMENU_EXPIRY_SMOKE_TIMEOUT_MS ?? 90000);

if (!rootPassword) throw new Error("KAFKAMENU_ROOT_PASSWORD is required");

const browser = await chromium.launch({ executablePath: edgePath, headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 900 } });

try {
  await page.goto(baseURL, { waitUntil: "networkidle" });
  const rootLogin = page.locator("#root-login-button");
  if (await rootLogin.isVisible()) {
    await rootLogin.click();
    await page.locator("#root-password").fill(rootPassword);
    await page.locator("#root-login-form button[type=submit]").click();
    await page.locator("#identity-name").filter({ hasText: "root" }).waitFor();
  }
  const session = await page.evaluate(async () => (await fetch("/api/v1/root/session")).json());
  const expiresInSeconds = Math.round((Date.parse(session.expires_at) - Date.now()) / 1000);
  if (expiresInSeconds > Math.floor(timeout / 1000)) {
    throw new Error(`root session expires in ${expiresInSeconds}s, beyond smoke timeout ${timeout}ms`);
  }

  const invalidation = await page.evaluate((timeout) => new Promise((resolve, reject) => {
    const source = new EventSource("/api/v1/watch/metadata");
    const timer = setTimeout(() => {
      source.close();
      reject(new Error("session expiry invalidation timeout"));
    }, timeout);
    source.addEventListener("session_context_invalidated", (event) => {
      clearTimeout(timer);
      source.close();
      resolve(JSON.parse(event.data));
    });
    source.onerror = () => {};
  }), timeout);

  if (invalidation.reason !== "session_expired") {
    throw new Error(`unexpected invalidation reason ${invalidation.reason}`);
  }
  await page.locator("#root-login-button").waitFor({ timeout: 10000 });
  console.log(JSON.stringify({ baseURL, expiresInSeconds, invalidation: invalidation.reason, loginRequired: true }, null, 2));
} finally {
  await browser.close();
}

