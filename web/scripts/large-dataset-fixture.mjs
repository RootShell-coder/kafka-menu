const TOTAL_USERS = 500;

export async function installLargeUsersFixture(page, baseURL) {
  const users = Array.from({ length: TOTAL_USERS }, (_, index) => ({
    source: "oidc:large-dataset",
    id: `subject-${String(index).padStart(4, "0")}`,
    username: `user-${String(index).padStart(4, "0")}`,
    created_at: "2026-01-01T00:00:00Z",
    last_seen_at: new Date(Date.UTC(2026, 0, 1, 0, index)).toISOString(),
    group_ids: index % 3 === 0 ? ["reader"] : index % 3 === 1 ? ["admin"] : [],
  }));
  await page.route(`${baseURL}/api/v1/access/principals*`, async (route) => {
    const url = new URL(route.request().url());
    const size = Math.max(1, Math.min(500, Number(url.searchParams.get("page_size") ?? 25)));
    const filter = (url.searchParams.get("filter") ?? "").toLowerCase();
    const sort = url.searchParams.get("sort") || "username";
    const desc = url.searchParams.get("order") === "desc";
    const offset = decodeOffset(url.searchParams.get("page_token"));
    const rows = users.filter((user) => Object.values(user).flat().join(" ").toLowerCase().includes(filter));
    rows.sort((left, right) => String(sortValue(left, sort)).localeCompare(String(sortValue(right, sort)), undefined, { numeric: true }) * (desc ? -1 : 1));
    const pageRows = rows.slice(offset, offset + size);
    const nextOffset = offset + pageRows.length;
    await route.fulfill({
      contentType: "application/json",
      body: JSON.stringify({ server_time: new Date().toISOString(), principals: pageRows, total: rows.length, next_page_token: nextOffset < rows.length ? encodeOffset(nextOffset) : undefined }),
    });
  });
  await page.route(`${baseURL}/api/v1/access/effective*`, async (route) => {
    const url = new URL(route.request().url());
    if (!url.searchParams.has("principal_id")) return route.fallback();
    const source = url.searchParams.get("source") ?? ""; const id = url.searchParams.get("principal_id") ?? "";
    await route.fulfill({ contentType: "application/json", body: JSON.stringify({ server_time:new Date().toISOString(),principal:{source,id},group:{id:`effective:${source}:${id}`,name:"No access profiles assigned",kind:"custom",readonly:true,capabilities:[],role_bindings:[]},capabilities:[],cluster:{id:"local",name:"Local Kafka",readonly:false,credentials_mode:"read_write"},total:0 }) });
  });
  await page.route("**/api/v1/access/users/**/groups", async (route) => {
    if (route.request().method() !== "PUT") return route.fallback();
    const segments = new URL(route.request().url()).pathname.split("/").filter(Boolean);
    const usersIndex = segments.indexOf("users");
    const source = decodeURIComponent(segments[usersIndex + 1] ?? "");
    const id = decodeURIComponent(segments[usersIndex + 2] ?? "");
    const body = route.request().postDataJSON();
    const user = users.find((candidate) => candidate.source === source && candidate.id === id);
    if (!user) return route.fulfill({ status: 404, contentType: "application/json", body: JSON.stringify({ error: { message: "user not found" } }) });
    user.group_ids = Array.isArray(body.group_ids) ? [...body.group_ids] : [];
    await route.fulfill({ status: 204 });
  });
  await page.route(`${baseURL}/api/v1/audit*`, async (route) => {
    await route.fulfill({ contentType: "application/json", body: JSON.stringify({ server_time:new Date().toISOString(),events:[],total:0 }) });
  });
}

export async function checkLargeUsersDataset(page, openScreen) {
  const started = performance.now();
  await openScreen("Users");
  await page.waitForFunction(() => document.querySelector("#topic-count")?.textContent?.includes("of 500"), null, { timeout: 5000 });
  const initialLoadMs = Math.round(performance.now() - started);
  const selected = page.locator("#topics-body tr:not(.user-expanded-row)").nth(9); await selected.click();
  await page.locator("#topics-body .user-expanded-row").waitFor({ state: "visible", timeout: 5000 });
  const selectedText = (await selected.innerText()).replaceAll(/\s+/g, " ").trim();
  const roleSetSearch = page.locator("#topics-body .user-expanded-row .access-profile-search");
  await roleSetSearch.focus();
  await page.evaluate(() => {
    const table = document.querySelector(".table-wrap");
    if (table instanceof HTMLElement) table.scrollTop = 80;
  });
  const beforeWatcher = await page.locator("html").getAttribute("data-session-refresh-last-started-at");
  const beforeWatcherFinished = await page.locator("html").getAttribute("data-session-refresh-last-finished-at");
  await page.evaluate(() => window.dispatchEvent(new Event("kafkamenu:group-assignment-changed")));
  await page.waitForFunction((previous) => document.documentElement.dataset.sessionRefreshLastStartedAt !== previous, beforeWatcher, { timeout: 5000 });
  await page.waitForFunction((previous) => document.documentElement.dataset.sessionRefreshLastFinishedAt !== previous, beforeWatcherFinished, { timeout: 10000 });
  await page.waitForFunction((expected) => document.querySelector("#topics-body tr.selected")?.textContent?.replaceAll(/\s+/g," ").trim() === expected, selectedText, { timeout: 5000 });
  const watcherState = await page.evaluate(() => ({
    focusStable: document.activeElement?.classList.contains("access-profile-search") ?? false,
    scrollStable: (document.querySelector(".table-wrap")?.scrollTop ?? 0) > 0,
  }));
  const admin = page.locator('#topics-body .user-expanded-row .access-profile-option[data-group-id="admin"] input');
  if (await admin.count()) {
    await admin.check();
    await page.getByRole("button", { name: "Save roles", exact: true }).click();
    await page.locator("dialog[open]").getByRole("button", { name: "Save roles", exact: true }).click();
    await page.waitForFunction(() => document.querySelector("#topics-body tr.selected")?.textContent?.toLowerCase().includes("admin"), null, { timeout: 5000 });
  }
  const assignmentStable = await page.locator("#topics-body tr.selected").count() === 1;
  const inlineActionPlacement = await page.locator("#topics-body .user-expanded-row .user-inline-actions").isVisible();
  const clusterSelectionAvailable = await page.locator("#topics-body .user-expanded-row select[aria-label='Simulation cluster'] option").count() > 0;
  const detailsInformationOnly = await page.locator("#details-actions").evaluate((element) => element.childElementCount === 0);
  await selected.click();
  await page.locator("#topics-body .user-expanded-row").waitFor({ state: "detached", timeout: 5000 });
  await selected.click();
  await page.locator("#topics-body .user-expanded-row").waitFor({ state: "visible", timeout: 5000 });
  const inlineToggleStable = await page.locator("#topics-body .user-expanded-row").count() === 1;
  await page.locator("#table-next").click();
  await page.waitForFunction(() => document.querySelector("#table-page-status")?.textContent?.startsWith("Page 2"), null, { timeout: 5000 });
  await page.waitForFunction(() => document.querySelector("#topics-body tr:first-child")?.textContent?.includes("user-0025"), null, { timeout: 5000 });
  const secondPageFirst = (await page.locator("#topics-body tr").first().innerText()).replaceAll(/\s+/g, " ").trim();
  const filter = page.locator("#topic-filter"); await filter.fill("user-0499");
  await page.waitForFunction(() => document.querySelector("#topic-count")?.textContent?.trim() === "1-1 of 1", null, { timeout: 5000 });
  const filtered = (await page.locator("#topics-body tr").first().innerText()).replaceAll(/\s+/g, " ").trim();
  await filter.fill("");
  return { total: TOTAL_USERS, initialLoadMs, selectionStable: assignmentStable, focusStable: watcherState.focusStable, scrollStable: watcherState.scrollStable, assignmentStable, inlineActionPlacement, clusterSelectionAvailable, detailsInformationOnly, inlineToggleStable, secondPageFirst, filtered, responsive: initialLoadMs < 5000 && secondPageFirst.includes("user-0025") && filtered.includes("user-0499") };
}

function sortValue(user, sort) { if(sort==="source")return user.source;if(sort==="last_seen")return user.last_seen_at;if(sort==="groups")return user.group_ids.join(",");return user.username; }
function encodeOffset(offset) { return Buffer.from(JSON.stringify({ offset })).toString("base64url"); }
function decodeOffset(token) { if(!token)return 0;try{return Number(JSON.parse(Buffer.from(token,"base64url").toString("utf8")).offset)||0;}catch{return 0;} }
