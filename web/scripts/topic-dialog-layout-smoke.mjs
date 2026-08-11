import { chromium } from "playwright-core";

const baseURL = process.env.KAFKAMENU_WEBUI_URL ?? "http://127.0.0.1:18080";
const rootPassword = process.env.KAFKAMENU_ROOT_PASSWORD;
if (!rootPassword) throw new Error("KAFKAMENU_ROOT_PASSWORD is required");

const browser = await chromium.launch({ executablePath: process.env.EDGE_PATH ?? "/usr/bin/chromium", headless: true });
const page = await browser.newPage({ viewport: { width: 1600, height: 900 } });
try {
  await page.goto(baseURL, { waitUntil: "domcontentloaded" });
  const login = page.locator("#root-login-button");
  if (await login.isVisible()) {
    await login.click();
    await page.locator("#root-password").fill(rootPassword);
    await page.locator("#root-login-form button[type=submit]").click();
  }
  await page.locator("#identity-name").filter({ hasText: "root" }).waitFor();

  const topics = page.locator("#navigation .nav-button").filter({ hasText: /^Topics & Messages$/ });
  await topics.scrollIntoViewIfNeeded();
  await topics.click();
  const create = page.locator("#screen-actions button").filter({ hasText: /^Create topic$/ });
  await create.waitFor({ state: "visible" });
  await create.click();

  const layout = await page.locator("#topic-config-set").evaluate((textarea) => {
    const field = textarea.closest("label");
    const caption = field.querySelector("span");
    const range = document.createRange();
    range.selectNodeContents(caption);
    return {
      fieldWidth: Math.round(field.getBoundingClientRect().width),
      inputWidth: Math.round(textarea.getBoundingClientRect().width),
      captionLines: new Set([...range.getClientRects()].map((rect) => Math.round(rect.top))).size,
    };
  });
  if (layout.captionLines > 1 || layout.inputWidth < layout.fieldWidth - 2) {
    throw new Error(`Additional overrides layout is narrow: ${JSON.stringify(layout)}`);
  }
  console.log(JSON.stringify(layout));
} finally {
  await browser.close();
}
