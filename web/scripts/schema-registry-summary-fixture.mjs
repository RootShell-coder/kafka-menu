export async function checkSchemaRegistrySummary(page, openScreen, expectedSubject = "") {
  const workspaceSubject = expectedSubject || "kafkamenu-schema-workspace";
  let compatibilityMutation = null;
  let deleteMutation = null;
  let conflictOccurred = false;
  let subjectVersionReads = 0;
  let advancedPreview = null;
  const workspaceRoute = async (route) => {
    const path = new URL(route.request().url()).pathname;
    const subjectPath = `/api/v1/schema-registry/subjects/${encodeURIComponent(workspaceSubject)}/versions`;
    if (route.request().method() === "GET" && path === "/api/v1/schema-registry/capabilities") {
      return route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ schema_types: ["AVRO", "JSON", "PROTOBUF"], metadata_advertised: true, rule_set_advertised: true, normalize_advertised: true, restore_supported: false, restore_explanation: "The standard API does not advertise restore support", server_time: new Date().toISOString() }) });
    }
    if (route.request().method() === "PUT" && path === "/api/v1/schema-registry/config") {
      compatibilityMutation = route.request().postDataJSON();
      return route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ success: true, level: compatibilityMutation.level }) });
    }
    if (route.request().method() === "DELETE" && path === `/api/v1/schema-registry/subjects/${encodeURIComponent(workspaceSubject)}/versions/2`) {
      deleteMutation = route.request().postDataJSON();
      return route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ success: true, version: 2 }) });
    }
    if (route.request().method() === "POST" && path.endsWith("/versions/preview")) {
      const previewBody = route.request().postDataJSON();
      if (previewBody.metadata || previewBody.rule_set || previewBody.normalize) advancedPreview = previewBody;
      const existing = path === `${subjectPath}/preview`;
      return route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ valid: true, diagnostics: [], compatibility_checked: existing, compatible: true, compatibility_messages: [existing ? "Compatible" : "New subject has no previous version to compare"], existing_subject: existing, base_version: existing ? 2 : 0, preview_token: "fixture.preview", expires_at: "2099-01-01T00:00:00Z" }) });
    }
    if (route.request().method() === "POST" && path === subjectPath) {
      conflictOccurred = true;
      return route.fulfill({ status: 409, contentType: "application/json", body: JSON.stringify({ error: { code: "schema_concurrent_update", message: "schema subject changed after preview; review the latest version and preview again" } }) });
    }
    if (path === subjectPath) {
      subjectVersionReads += 1;
      const versions = conflictOccurred ? [1, 2, 3] : [1, 2];
      return route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ subject: workspaceSubject, versions, total: versions.length }) });
    }
    if (path === `${subjectPath}/2/referenced-by`) return route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ versions: [{ subject: workspaceSubject, version: 1 }] }) });
    if (path === `${subjectPath}/1/referenced-by`) return route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ versions: [] }) });
    if (path === `${subjectPath}/1` || path === `${subjectPath}/2` || path === `${subjectPath}/3`) {
      const version = Number(path.at(-1));
      const properties = version === 1 ? { id: { type: "integer" } }
        : version === 2 ? { id: { type: "integer" }, name: { type: "string" } }
          : { id: { type: "integer" }, name: { type: "string" }, remote: { type: "number" } };
      return route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ schema: { subject: workspaceSubject, version, id: 40 + version, schema_type: "JSON", schema: JSON.stringify({ type: "object", properties }), references: version === 2 ? [{ name: "previous", subject: workspaceSubject, version: 1 }] : [] } }) });
    }
    if (path === "/api/v1/schema-registry/schemas/ids/42") return route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ schema: { id: 42, schema_type: "JSON", schema: "{}", references: [] }, versions: [{ subject: workspaceSubject, version: 2 }] }) });
    return route.fallback();
  };
  await page.route("**/api/v1/schema-registry/**", workspaceRoute);
  await openScreen("Schema Registry");
  const rows = page.locator("#topics-body tr");
  await rows.first().waitFor({ state: "visible", timeout: 30000 });
  const firstText = (await rows.first().textContent())?.trim() ?? "";
  if (!expectedSubject && /no schema subjects/i.test(firstText)) {
    await page.unroute("**/api/v1/schema-registry/**", workspaceRoute);
    return { skipped: true };
  }
  const subject = expectedSubject || (await rows.first().locator("td").first().textContent())?.trim() || "";
  await page.waitForFunction((name) => {
    const row = [...document.querySelectorAll("#topics-body tr")].find((candidate) => candidate.children[0]?.textContent?.trim() === name);
    if (!row) return false;
    return [...row.children].slice(1).every((cell) => cell.textContent?.trim() && cell.textContent.trim() !== "-");
  }, subject, { timeout: 15000 });
  const values = await page.locator("#topics-body tr").filter({ has: page.locator("td", { hasText: subject }) }).first().locator("td").allTextContents();
  const workspace = page.locator(".schema-workspace");
  await workspace.waitFor({ state: "visible" });
  const canonicalHighlight = await workspace.locator(".schema-source .json-key").count() > 0 && await workspace.locator(".schema-source .json-string").count() > 0;
  const versionHistory = await workspace.locator("[data-schema-version] option").count() === 2;
  await workspace.locator("[data-schema-compare]").selectOption("1");
  await workspace.getByRole("button", { name: "Side by side", exact: true }).click();
  const sideBySide = await workspace.locator(".schema-side-by-side > section").count() === 2;
  await workspace.getByRole("button", { name: "Unified diff", exact: true }).click();
  await workspace.locator("pre").filter({ hasText: '"name"' }).waitFor();
  const unifiedDiff = (await workspace.locator("pre").textContent())?.includes('+    "name"') ?? false;
  await workspace.getByRole("button", { name: "Raw", exact: true }).click();
  const viewPreferenceSaved = await page.evaluate(() => localStorage.getItem("kafkamenu.schema.view-mode")) === "raw";
  await workspace.locator("[data-schema-id]").fill("42");
  await workspace.getByRole("button", { name: "Find", exact: true }).click();
  await workspace.getByText("ID 42 · JSON", { exact: true }).waitFor();
  const idLookup = await workspace.getByRole("button", { name: `${workspaceSubject} v2`, exact: true }).isVisible();
  const reverseNavigation = await workspace.locator(".schema-links").filter({ hasText: "Referenced by" }).getByRole("button", { name: `${workspaceSubject} v1`, exact: true }).isVisible();
  await page.locator("#screen-actions").getByRole("button", { name: "Register schema", exact: true }).click();
  const editor = page.locator(".schema-editor-dialog");
  await editor.waitFor({ state: "visible" });
  const editorJSONHighlight = await editor.locator(".json-key").count() > 0;
  await editor.locator('[name="schema-type"]').selectOption("PROTOBUF");
  await editor.locator('[name="schema-source"]').fill('syntax = "proto3";\nmessage Record { string id = 1; }');
  const editorProtoHighlight = await editor.locator(".schema-keyword").count() > 0;
  await editor.getByRole("button", { name: "Add reference", exact: true }).click();
  const referenceForm = await editor.locator("[data-reference-name]").count() === 1 && await editor.locator("[data-reference-subject]").count() === 1 && await editor.locator("[data-reference-version]").count() === 1;
  await editor.getByRole("button", { name: "Remove", exact: true }).click();
  await editor.getByRole("button", { name: "Add property", exact: true }).click();
  await editor.locator("[data-option-key]").fill("owner");
  await editor.locator("[data-option-value]").fill("payments");
  await editor.getByRole("button", { name: "Add tag mapping", exact: true }).click();
  await editor.locator("[data-tag-entity]").fill("order.customer");
  await editor.locator("[data-tag-values]").fill("PII, private");
  await editor.getByLabel("Sensitive property names", { exact: true }).fill("token, password");
  await editor.getByRole("button", { name: "Add rule", exact: true }).click();
  await editor.locator("[data-rule-name]").fill("valid-order");
  await editor.locator("[data-rule-type]").fill("CEL");
  await editor.locator("[data-rule-expr]").fill("message.id > 0");
  await editor.locator("[data-rule-params]").fill("severity=error");
  await editor.locator("[data-schema-normalize]").check();
  await editor.locator('[name="subject"]').fill("kafkamenu-schema-editor-check");
  await editor.getByRole("button", { name: "Preview", exact: true }).click();
  await editor.getByText("Schema is valid. This is a new subject.", { exact: false }).waitFor();
  await editor.locator('[name="confirmation"]').fill("REGISTER kafkamenu-schema-editor-check");
  const previewGated = await editor.locator('button[type="submit"]').isEnabled();
  const advancedFields = advancedPreview?.metadata?.properties?.owner === "payments"
    && advancedPreview?.metadata?.tags?.["order.customer"]?.join(",") === "PII,private"
    && advancedPreview?.metadata?.sensitive?.join(",") === "token,password"
    && advancedPreview?.rule_set?.domainRules?.[0]?.name === "valid-order"
    && advancedPreview?.rule_set?.domainRules?.[0]?.params?.severity === "error"
    && advancedPreview?.normalize === true;
  await editor.getByRole("button", { name: "Cancel", exact: true }).click();
  await page.locator("#screen-actions").getByRole("button", { name: "New version", exact: true }).click();
  const concurrentEditor = page.locator(".schema-editor-dialog");
  const draft = '{"type":"object","properties":{"id":{"type":"integer"},"draft":{"type":"boolean"}}}';
  await concurrentEditor.locator('[name="schema-source"]').fill(draft);
  const readsBeforeWatcher = subjectVersionReads;
  await page.evaluate(() => window.dispatchEvent(new Event("kafkamenu:schema-registry-changed")));
  for (let attempt = 0; attempt < 50 && subjectVersionReads <= readsBeforeWatcher; attempt += 1) await page.waitForTimeout(100);
  const watcherTargetedRefresh = subjectVersionReads > readsBeforeWatcher;
  const draftPreserved = await concurrentEditor.locator('[name="schema-source"]').inputValue() === draft;
  await concurrentEditor.getByRole("button", { name: "Preview", exact: true }).click();
  await concurrentEditor.locator('[name="confirmation"]').fill(`REGISTER ${workspaceSubject}`);
  await concurrentEditor.locator('button[type="submit"]').click();
  await concurrentEditor.getByText("Latest version vs your draft:", { exact: false }).waitFor();
  const conflictText = await concurrentEditor.locator("[data-diagnostics]").textContent() ?? "";
  const concurrentDiff = conflictText.includes('"remote"') && conflictText.includes('"draft"');
  await concurrentEditor.getByRole("button", { name: "Cancel", exact: true }).click();
  await page.locator("#screen-actions").getByRole("button", { name: "Global compatibility", exact: true }).click();
  const compatibilityDialog = page.locator(".schema-management-dialog");
  await compatibilityDialog.locator("select").selectOption("FULL");
  await compatibilityDialog.getByRole("button", { name: "Preview", exact: true }).click();
  await compatibilityDialog.locator("input").fill("SET COMPATIBILITY GLOBAL FULL");
  const compatibilityPreviewGated = await compatibilityDialog.locator('button[type="submit"]').isEnabled();
  await compatibilityDialog.locator('button[type="submit"]').click();
  await compatibilityDialog.waitFor({ state: "detached" });
  await page.locator("#screen-actions").getByRole("button", { name: "Subject compatibility", exact: true }).click();
  const subjectCompatibilityDialog = page.locator(".schema-management-dialog");
  const inheritanceOption = await subjectCompatibilityDialog.locator('option[value="INHERIT_GLOBAL"]').textContent() === "Inherit global policy";
  await subjectCompatibilityDialog.getByRole("button", { name: "Cancel", exact: true }).click();
  await page.locator("#screen-actions").getByRole("button", { name: "Delete version", exact: true }).click();
  const deleteDialog = page.locator(".schema-management-dialog");
  await deleteDialog.locator('input[type="checkbox"]').check();
  await deleteDialog.getByRole("button", { name: "Preview deletion", exact: true }).click();
  await deleteDialog.locator('input:not([type="checkbox"])').fill(`PERMANENT DELETE VERSION ${workspaceSubject} v2`);
  const deletePreviewGated = await deleteDialog.locator('button[type="submit"]').isEnabled();
  await deleteDialog.locator('button[type="submit"]').click();
  await deleteDialog.waitFor({ state: "detached" });
  await page.locator("#screen-actions").getByRole("button", { name: "New version", exact: true }).click();
  const staleSessionEditor = page.locator(".schema-editor-dialog");
  await staleSessionEditor.locator('[name="schema-source"]').fill('{"stale_cluster_draft":true}');
  await page.evaluate(() => window.dispatchEvent(new CustomEvent("kafkamenu:session-context-invalidated", { detail: { reason: "selection_changed" } })));
  await staleSessionEditor.waitFor({ state: "detached" });
  const sessionDraftCleared = await page.locator(".schema-editor-dialog").count() === 0;
  await page.unroute("**/api/v1/schema-registry/**", workspaceRoute);
  return {
    skipped: false,
    subject,
    schemaType: values[1]?.trim() ?? "",
    latest: values[2]?.trim() ?? "",
    versions: values[3]?.trim() ?? "",
    compatibility: values[4]?.trim() ?? "",
    references: values[5]?.trim() ?? "",
    versionHistory, canonicalHighlight, sideBySide, unifiedDiff, viewPreferenceSaved, idLookup, reverseNavigation,
    editorJSONHighlight, editorProtoHighlight, referenceForm, previewGated, advancedFields, watcherTargetedRefresh, draftPreserved, concurrentDiff,
    compatibilityPreviewGated,
    compatibilityMutation: compatibilityMutation?.level === "FULL" && compatibilityMutation?.confirmation === "SET COMPATIBILITY GLOBAL FULL",
    inheritanceOption,
    deletePreviewGated,
    deleteMutation: deleteMutation?.permanent === true && deleteMutation?.confirmation === `PERMANENT DELETE VERSION ${workspaceSubject} v2`,
    sessionDraftCleared,
  };
}
