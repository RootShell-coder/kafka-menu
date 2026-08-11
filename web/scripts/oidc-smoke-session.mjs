export async function establishOIDCSmokeSession({ page, context, baseURL, username, password, contextAPI }) {
  await page.goto(new URL("/auth/oidc/login", baseURL).toString(), { waitUntil: "domcontentloaded" });
  const usernameField = page.locator("#username");
  if (await usernameField.isVisible()) {
    await usernameField.fill(username);
    await page.locator("#password").fill(password);
    await page.locator("#kc-login").click();
  }
  if (page.url().includes("/login-actions/required-action")) {
    for (const [id, value] of Object.entries({ firstName: "Kafka Menu", lastName: "Alice", email: `${username}@example.invalid` })) {
      const field = page.locator(`#${id}`);
      if (await field.count() > 0 && await field.isEditable() && !(await field.inputValue()).trim()) await field.fill(value);
    }
    await page.locator("#kc-form-buttons input[type=submit], #kc-form-buttons button[type=submit]").first().click();
  }
  const callbackURL = new URL(page.url());
  if (callbackURL.pathname === "/auth/oidc/callback" && callbackURL.origin !== new URL(baseURL).origin) {
    throw new Error(`OIDC callback origin ${callbackURL.origin} does not match WebUI origin ${new URL(baseURL).origin}; use the PUBLIC_BASE_URL host`);
  }
  const deadline = Date.now() + 30000;
  while (Date.now() < deadline) {
    const response = await contextAPI(context, "/api/v1/oidc/session", "GET", undefined, "", baseURL);
    if (response.ok && response.payload?.authenticated) return response.payload;
    await page.waitForTimeout(250);
  }
  throw new Error(`OIDC login did not establish a smoke session; final URL=${page.url()}`);
}
