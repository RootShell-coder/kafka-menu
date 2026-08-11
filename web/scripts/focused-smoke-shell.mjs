import { chromium } from "playwright-core";

export async function openRootSmokePage() {
  const baseURL = process.env.KAFKAMENU_WEBUI_URL ?? "http://127.0.0.1:18080";
  const rootPassword = process.env.KAFKAMENU_ROOT_PASSWORD;
  if (!rootPassword) throw new Error("KAFKAMENU_ROOT_PASSWORD is required");
  const browser = await chromium.launch({ executablePath: process.env.EDGE_PATH ?? "/usr/bin/chromium", headless: true });
  const page = await browser.newPage({ viewport: { width: 1600, height: 900 } });
  await page.goto(baseURL, { waitUntil: "domcontentloaded" });
  const login = page.locator("#root-login-button");
  await page.waitForFunction(() => {
    const identity = document.querySelector("#identity-name");
    const loginButton = document.querySelector("#root-login-button");
    return identity?.textContent?.trim() === "root" || (loginButton instanceof HTMLElement && !loginButton.hidden);
  });
  if (await login.isVisible()) {
    await login.click();
    await page.locator("#root-password").fill(rootPassword);
    await page.locator("#root-login-form button[type=submit]").click();
  }
  await page.locator("#identity-name").filter({ hasText: "root" }).waitFor();
  await page.locator("#navigation .nav-button").first().waitFor({ state: "attached" });
  return { browser, page, openScreen: (label) => openScreen(page, label) };
}

async function openScreen(page, label) {
  const navigation = page.locator("#navigation .nav-button").filter({ hasText: new RegExp(`^${escapeRegex(label)}$`) });
  await navigation.waitFor({ state: "attached" });
  await navigation.scrollIntoViewIfNeeded();
  await navigation.click({ noWaitAfter: true });
  await page.waitForFunction((expected) => document.querySelector("#navigation .nav-button.active")?.textContent?.trim() === expected, label);
}

function escapeRegex(value) { return value.replaceAll(/[.*+?^${}()|[\]\\]/g, "\\$&"); }
