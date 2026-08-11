import { openRootSmokePage } from "./focused-smoke-shell.mjs";

const { browser, page, openScreen } = await openRootSmokePage();
const rows = new Map([
  ["schema_registry", [endpoint("schema-primary", "Schema primary", "schema_registry", true)]],
  ["ksqldb", [endpoint("ksql-primary", "ksqlDB primary", "ksqldb", true)]],
  ["kafka_connect", [endpoint("connect-primary", "Connect primary", "kafka_connect", true)]],
]);
const mutations = [];

await page.route("**/api/v1/platform/endpoints?kind=*", async (route) => {
  const kind = new URL(route.request().url()).searchParams.get("kind");
  await route.fulfill({ contentType: "application/json", body: JSON.stringify({ server_time: new Date().toISOString(), endpoints: rows.get(kind) ?? [] }) });
});
await page.route("**/api/v1/platform/endpoints", async (route) => {
  const request = route.request();
  if (request.method() !== "POST") return route.fallback();
  const body = request.postDataJSON();
  mutations.push({ method: "POST", body });
  const created = { ...endpoint("ksqldb-created", body.name, body.kind, false), credentials_configured: Boolean(body.credential) };
  rows.get(body.kind).push(created);
  await route.fulfill({ status: 201, contentType: "application/json", body: JSON.stringify(created) });
});
await page.route("**/api/v1/platform/endpoints/*", async (route) => {
  const request = route.request();
  const parts = new URL(request.url()).pathname.split("/").filter(Boolean);
  const id = decodeURIComponent(parts.at(-1) === "select" ? parts.at(-2) : parts.at(-1));
  const found = [...rows.values()].flat().find((item) => item.id === id);
  if (!found) return route.fulfill({ status: 404, contentType: "application/json", body: '{"error":{"message":"not found"}}' });
  if (request.method() === "POST" && parts.at(-1) === "select") {
    for (const item of rows.get(found.kind)) item.selected = item.id === id;
    return route.fulfill({ contentType: "application/json", body: JSON.stringify({ ...found, selected: true }) });
  }
  const body = request.postDataJSON();
  mutations.push({ method: request.method(), body });
  if (request.method() === "PUT") {
    Object.assign(found, { name: body.name, enabled: body.enabled, default: body.default });
    return route.fulfill({ contentType: "application/json", body: JSON.stringify(found) });
  }
  if (request.method() === "DELETE") {
    if (body.confirmation !== found.name) return route.fulfill({ status: 400, contentType: "application/json", body: '{"error":{"message":"confirmation required"}}' });
    const list = rows.get(found.kind);
    list.splice(list.indexOf(found), 1);
    return route.fulfill({ status: 204, body: "" });
  }
  return route.fallback();
});

try {
  await openScreen("Clusters");
  await page.getByRole("button", { name: "Platform endpoints", exact: true }).click();
  const dialog = page.locator("dialog.platform-endpoint-dialog[open]");
  await dialog.getByText("Schema primary", { exact: true }).waitFor();
  await dialog.locator("[data-kind]").selectOption("ksqldb");
  await dialog.getByText("ksqlDB primary", { exact: true }).waitFor();
  await dialog.getByRole("button", { name: "New endpoint", exact: true }).click();
  const form = dialog.locator("[data-editor]");
  await form.locator('[name="name"]').fill("Analytics ksqlDB");
  await form.locator('[name="url"]').fill("https://ksql-analytics.example.test");
  await form.locator('[name="credential_action"]').selectOption("basic");
  await form.locator('[name="username"]').fill("operator");
  await form.locator('[name="password"]').fill("write-only-secret");
  await form.getByRole("button", { name: "Save endpoint", exact: true }).click();
  await dialog.getByText("Analytics ksqlDB", { exact: true }).waitFor();
  const responseRedacted = !await dialog.getByText("write-only-secret", { exact: true }).count()
    && !await dialog.getByText("ksql-analytics.example.test", { exact: false }).count();

  const createdRow = dialog.getByRole("row").filter({ hasText: "Analytics ksqlDB" });
  await createdRow.getByRole("button", { name: "Edit", exact: true }).click();
  const savedURLNotLoaded = await form.locator('[name="url"]').inputValue() === "";
  await form.locator('[name="name"]').fill("Analytics renamed");
  await form.getByRole("button", { name: "Save endpoint", exact: true }).click();
  await dialog.getByText("Analytics renamed", { exact: true }).waitFor();
  const updatePreservedURL = !Object.hasOwn(mutations.find((item) => item.method === "PUT")?.body ?? {}, "url");

  const renamedRow = dialog.getByRole("row").filter({ hasText: "Analytics renamed" });
  await renamedRow.getByRole("button", { name: "Delete", exact: true }).click();
  const confirmation = page.locator("dialog.platform-endpoint-delete-dialog[open]");
  const deleteDisabledBeforeMatch = await confirmation.getByRole("button", { name: "Delete endpoint", exact: true }).isDisabled();
  await confirmation.getByLabel("Endpoint deletion confirmation").fill("Analytics renamed");
  await confirmation.getByRole("button", { name: "Delete endpoint", exact: true }).click();
  await dialog.getByText("Analytics renamed", { exact: true }).waitFor({ state: "detached" });

  const createdRequest = mutations.find((item) => item.method === "POST")?.body;
  const result = {
    threePlatforms: rows.size === 3,
    ordinaryFields: Boolean(createdRequest?.name && createdRequest?.url && createdRequest?.credential?.auth_type === "basic"),
    responseRedacted,
    savedURLNotLoaded,
    updatePreservedURL,
    exactDeleteConfirmation: deleteDisabledBeforeMatch,
    deleteSentNameOnly: mutations.find((item) => item.method === "DELETE")?.body?.confirmation === "Analytics renamed",
  };
  if (!Object.values(result).every(Boolean)) throw new Error(`platform endpoint manager check failed: ${JSON.stringify(result)}`);
  console.log(JSON.stringify(result));
} finally {
  await browser.close();
}

function endpoint(id, name, kind, defaultEndpoint) {
  return {
    id, kind, name, enabled: true, default: defaultEndpoint, selected: defaultEndpoint,
    request_timeout_ms: 10000, row_limit: 500, byte_limit: 33554432,
    health_status: "online", credentials_configured: false,
  };
}

