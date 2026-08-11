import { access } from "node:fs/promises";
import path from "node:path";
import { waitForExternalRestart } from "./restart-barrier.mjs";

export function createCoreMutationFixtures(runtime) {
  const { page, browserAPI, cleanupAPI, waitForDurableOperation, openScreen, ensureRootSession, baseURL, restartBarrierDir, fixtureResults, fixtureCleanupErrors, fixtureACL, fixtureQuota, fixtureConsumerTopic, fixtureInactiveGroup, fixtureStaticGroup, fixtureStaticMember, fixtureTopicLifecycle, fixtureUncleanGroup, fixtureUncleanReadRole, fixtureUncleanElectionRole } = runtime;

  async function waitForBarrierFile(name, timeoutMs = 120000) {
    const file = path.join(restartBarrierDir, name);
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      try {
        await access(file);
        return;
      } catch {
        await page.waitForTimeout(250);
      }
    }
    throw new Error(`timed out waiting for external barrier ${name}`);
  }
  
  async function waitForBrokerConfig(brokerID, name, predicate, timeoutMs = 30000) {
    const deadline = Date.now() + timeoutMs;
    let observed = null;
    while (Date.now() < deadline) {
      const response = await browserAPI(`/api/v1/brokers/configs?broker_id=${brokerID}&page_size=100&filter=${encodeURIComponent(name)}`, "GET");
      observed = (response.configs ?? []).find((item) => item.broker_id === brokerID && item.name === name) ?? null;
      if (observed && predicate(observed)) return observed;
      await page.waitForTimeout(250);
    }
    throw new Error(`broker ${brokerID} config ${name} did not reach expected state: ${JSON.stringify(observed)}`);
  }
  
  function kafkaConfigValueEquals(actual, expected) {
    if (actual === expected) return true;
    const actualNumber = Number(actual);
    const expectedNumber = Number(expected);
    return Number.isFinite(actualNumber) && Number.isFinite(expectedNumber) && actualNumber === expectedNumber;
  }
  
  async function runBrokerConfigMutationFixture() {
    const brokers = await browserAPI("/api/v1/brokers", "GET");
    const brokerID = brokers.brokers?.[0]?.id;
    if (!Number.isInteger(brokerID)) throw new Error("broker config fixture found no broker");
    const name = "log.cleaner.io.max.bytes.per.second";
    const original = await waitForBrokerConfig(brokerID, name, (item) => !item.sensitive && !item.readonly);
    const target = original.value === "10485760" ? "10485761" : "10485760";
    const setRequest = { broker_ids: [brokerID], set: { [name]: target }, delete: [], validate_only: true };
    const preview = await browserAPI("/api/v1/brokers/configs", "PATCH", setRequest);
    if (preview.status !== "previewed") throw new Error(`broker config set preview ended in ${preview.status}`);
    let overrideApplied = false;
    try {
      const applied = await browserAPI("/api/v1/brokers/configs", "PATCH", { ...setRequest, validate_only: false }, crypto.randomUUID());
      fixtureResults.push({ name: "Broker config set", result: await waitForDurableOperation(applied) });
      await waitForBrokerConfig(brokerID, name, (item) => kafkaConfigValueEquals(item.value, target) && !item.default);
      overrideApplied = true;
  
      const deleteRequest = { broker_ids: [brokerID], set: {}, delete: [name], validate_only: true };
      const deletePreview = await browserAPI("/api/v1/brokers/configs", "PATCH", deleteRequest);
      if (deletePreview.status !== "previewed") throw new Error(`broker config delete preview ended in ${deletePreview.status}`);
      const deleted = await browserAPI("/api/v1/brokers/configs", "PATCH", { ...deleteRequest, validate_only: false }, crypto.randomUUID());
      fixtureResults.push({ name: "Broker config delete", result: await waitForDurableOperation(deleted) });
      await waitForBrokerConfig(brokerID, name, (item) => kafkaConfigValueEquals(item.value, original.value) && item.source === original.source);
      overrideApplied = false;
    } finally {
      if (overrideApplied) {
        const cleanup = await cleanupAPI("/api/v1/brokers/configs", "PATCH", { broker_ids: [brokerID], set: {}, delete: [name], validate_only: false }, crypto.randomUUID());
        const cleanupResult = cleanup.ok ? await waitForDurableOperation(cleanup.payload).catch((error) => ({ operation: { status: "failed", error_message: String(error) } })) : { operation: { status: "failed", error_message: JSON.stringify(cleanup.payload) } };
        if (!["succeeded", "reconciled"].includes(cleanupResult.operation?.status)) fixtureCleanupErrors.push(`broker config cleanup failed: ${JSON.stringify(cleanupResult)}`);
      }
    }
  }
  
  async function waitForTopic(topic, predicate, timeoutMs = 30000) {
    const deadline = Date.now() + timeoutMs;
    let observed = null;
    while (Date.now() < deadline) {
      const response = await cleanupAPI(`/api/v1/topics/${encodeURIComponent(topic)}`, "GET");
      observed = response.ok ? response.payload?.topic ?? null : null;
      if (predicate(observed, response.status)) return observed;
      await page.waitForTimeout(250);
    }
    throw new Error(`topic ${topic} did not reach expected state: ${JSON.stringify(observed)}`);
  }
  
  async function runTopicMessageLifecycleFixture() {
    let created = false;
    try {
      const createRequest = { name: fixtureTopicLifecycle, partitions: 1, replication_factor: 3, configs: { "cleanup.policy": "delete" }, validate_only: true };
      const createPreview = await browserAPI("/api/v1/topics", "POST", createRequest);
      if (createPreview.status !== "previewed") throw new Error(`topic create preview ended in ${createPreview.status}`);
      const create = await browserAPI("/api/v1/topics", "POST", { ...createRequest, validate_only: false }, crypto.randomUUID());
      fixtureResults.push({ name: "Topic create", result: await waitForDurableOperation(create) });
      created = true;
      await waitForTopic(fixtureTopicLifecycle, (topic) => topic?.partitions?.length === 1);
  
      const produced = await browserAPI("/api/v1/messages", "POST", {
        topic: fixtureTopicLifecycle,
        partition: 0,
        key_base64: "c3RhZ2UxNQ==",
        value_base64: "bWVzc2FnZS1saWZlY3ljbGU=",
        headers: [{ key: "fixture", value_base64: "dHJ1ZQ==" }],
      }, crypto.randomUUID());
      fixtureResults.push({ name: "Message produce", result: await waitForDurableOperation(produced.result) });
      const producedOffset = produced.offset;
      const messages = await browserAPI(`/api/v1/messages?topic=${encodeURIComponent(fixtureTopicLifecycle)}&partition=0&start=offset&offset=${producedOffset}&limit=10&max_bytes=1048576&decode=base64`, "GET");
      if (!(messages.messages ?? []).some((item) => item.partition === 0 && item.offset === producedOffset)) throw new Error("produced message was not readable at its returned offset");
  
      const partitionRequest = { total_partitions: 2, validate_only: true };
      const partitionPreview = await browserAPI(`/api/v1/topics/${encodeURIComponent(fixtureTopicLifecycle)}/partitions`, "POST", partitionRequest);
      if (partitionPreview.status !== "previewed") throw new Error(`partition preview ended in ${partitionPreview.status}`);
      const partitions = await browserAPI(`/api/v1/topics/${encodeURIComponent(fixtureTopicLifecycle)}/partitions`, "POST", { ...partitionRequest, validate_only: false }, crypto.randomUUID());
      fixtureResults.push({ name: "Topic partitions", result: await waitForDurableOperation(partitions) });
      await waitForTopic(fixtureTopicLifecycle, (topic) => topic?.partitions?.length === 2);
  
      const configRequest = { set: { "retention.ms": "60000" }, delete: [], validate_only: true };
      const configPreview = await browserAPI(`/api/v1/topics/${encodeURIComponent(fixtureTopicLifecycle)}/configs`, "PATCH", configRequest);
      if (configPreview.status !== "previewed") throw new Error(`topic config preview ended in ${configPreview.status}`);
      const config = await browserAPI(`/api/v1/topics/${encodeURIComponent(fixtureTopicLifecycle)}/configs`, "PATCH", { ...configRequest, validate_only: false }, crypto.randomUUID());
      fixtureResults.push({ name: "Topic config set", result: await waitForDurableOperation(config) });
      await waitForTopic(fixtureTopicLifecycle, (topic) => topic?.configs?.["retention.ms"] === "60000");
  
      const deleteConfigRequest = { set: {}, delete: ["retention.ms"], validate_only: true };
      const deleteConfigPreview = await browserAPI(`/api/v1/topics/${encodeURIComponent(fixtureTopicLifecycle)}/configs`, "PATCH", deleteConfigRequest);
      if (deleteConfigPreview.status !== "previewed") throw new Error(`topic config reset preview ended in ${deleteConfigPreview.status}`);
      const deleteConfig = await browserAPI(`/api/v1/topics/${encodeURIComponent(fixtureTopicLifecycle)}/configs`, "PATCH", { ...deleteConfigRequest, validate_only: false }, crypto.randomUUID());
      fixtureResults.push({ name: "Topic config reset", result: await waitForDurableOperation(deleteConfig) });
      await waitForTopic(fixtureTopicLifecycle, (topic) => topic?.config_entries?.find((item) => item.name === "retention.ms")?.default === true);
  
      const deleteRecordsPreview = await browserAPI("/api/v1/messages/delete-records/preview", "POST", { topic: fixtureTopicLifecycle, partitions: [{ partition: 0, before_offset: producedOffset + 1 }] });
      if (deleteRecordsPreview.result?.status !== "previewed" || !deleteRecordsPreview.preview_token) throw new Error(`delete records preview failed: ${JSON.stringify(deleteRecordsPreview)}`);
      const deleteRecords = await browserAPI("/api/v1/messages/delete-records/apply", "POST", { preview_token: deleteRecordsPreview.preview_token, confirm_topic: fixtureTopicLifecycle }, crypto.randomUUID());
      fixtureResults.push({ name: "Delete records", result: await waitForDurableOperation(deleteRecords.result) });
      await waitForTopic(fixtureTopicLifecycle, (topic) => (topic?.partitions?.find((item) => item.id === 0)?.oldest ?? -1) >= producedOffset + 1);
    } finally {
      if (created) {
        const deletion = await cleanupAPI(`/api/v1/topics/${encodeURIComponent(fixtureTopicLifecycle)}`, "DELETE", { confirm_topic: fixtureTopicLifecycle }, crypto.randomUUID());
        if (deletion.ok) {
          const result = await waitForDurableOperation(deletion.payload).catch((error) => ({ operation: { status: "failed", error_message: String(error) } }));
          fixtureResults.push({ name: "Topic delete", result });
          if (["succeeded", "reconciled"].includes(result.operation?.status)) {
            await waitForTopic(fixtureTopicLifecycle, (topic, status) => !topic && status === 404);
            created = false;
          }
        }
        if (created) fixtureCleanupErrors.push(`topic lifecycle cleanup failed for ${fixtureTopicLifecycle}`);
      }
    }
  }
  
  async function cleanupMutationFixtures() {
    await cleanupAPI(`/api/v1/access/groups/${encodeURIComponent(fixtureUncleanGroup)}`, "DELETE").catch(() => null);
    for (const roleID of [fixtureUncleanElectionRole, fixtureUncleanReadRole]) {
      await cleanupAPI(`/api/v1/access/roles/${encodeURIComponent(roleID)}`, "DELETE").catch(() => null);
    }
    for (let attempt = 1; attempt <= 4; attempt += 1) {
      const previewResponse = await cleanupAPI("/api/v1/acls/delete-preview", "POST", { binding: fixtureACL });
      const preview = previewResponse.ok ? previewResponse.payload : null;
      if (!preview?.preview_token || !preview.matches?.length) break;
      const deletion = await cleanupAPI("/api/v1/acls", "DELETE", { preview_token: preview.preview_token, confirmation: `DELETE ${preview.matches.length} ACLS` }, crypto.randomUUID());
      if (deletion.ok) {
        const terminal = await waitForDurableOperation(deletion.payload?.result ?? deletion.payload).catch((error) => ({ operation: { status: "failed", error_message: String(error) } }));
        if (["succeeded", "reconciled"].includes(terminal.operation?.status)) break;
        fixtureCleanupErrors.push(`ACL cleanup operation ended in ${terminal.operation?.status}: ${terminal.operation?.error_message ?? "unknown error"}`);
        break;
      }
      if (deletion.status !== 409 || deletion.payload?.error?.code !== "acl_preview_stale" || attempt === 4) {
        fixtureCleanupErrors.push(`DELETE /api/v1/acls: HTTP ${deletion.status} ${JSON.stringify(deletion.payload)}`);
        break;
      }
      await page.waitForTimeout(250 * attempt);
    }
    const quotaDeletion = await cleanupAPI("/api/v1/quotas", "PATCH", { ...fixtureQuota, value: 0, remove: true }, crypto.randomUUID()).catch(() => null);
    if (quotaDeletion?.ok) await waitForDurableOperation(quotaDeletion.payload).catch((error) => fixtureCleanupErrors.push(`quota cleanup wait failed: ${String(error)}`));
    const scramDeletion = await cleanupAPI("/api/v1/scram", "DELETE", { user: "kafkamenu-smoke", mechanism: "SCRAM-SHA-256", confirmation: "kafkamenu-smoke:SCRAM-SHA-256" }, crypto.randomUUID()).catch(() => null);
    if (scramDeletion?.ok) await waitForDurableOperation(scramDeletion.payload).catch(() => null);
  }
  
  async function runTransferImportFixtures() {
    await openScreen("ACLs");
    const [aclChooser] = await Promise.all([
      page.waitForEvent("filechooser"),
      page.locator("#screen-actions button", { hasText: /^Import$/ }).click(),
    ]);
    await aclChooser.setFiles({
      name: "kafkamenu-acls-smoke.json",
      mimeType: "application/json",
      buffer: Buffer.from(JSON.stringify({ format: "kafkamenu.acls", version: 1, acls: [fixtureACL] })),
    });
    await page.locator("#confirm-dialog[open]").getByRole("button", { name: "Import", exact: true }).click();
    await page.locator("#status-text").filter({ hasText: "Imported 1 ACL bindings" }).waitFor({ timeout: 30000 });
    const aclFields = ["resource_type", "resource_name", "pattern_type", "principal", "host", "operation", "permission_type"];
    const aclDeadline = Date.now() + 30000;
    let aclImported = false;
    while (!aclImported && Date.now() < aclDeadline) {
      const aclPage = await browserAPI(`/api/v1/acls?page_size=100&filter=${encodeURIComponent(fixtureACL.resource_name)}&sort=resource&order=asc`, "GET");
      aclImported = (aclPage.acls ?? []).some((item) => aclFields.every((field) => item[field] === fixtureACL[field]));
      if (!aclImported) await page.waitForTimeout(250);
    }
    if (!aclImported) throw new Error("ACL import did not become visible through the broker read model");
    fixtureResults.push({ name: "ACL import", result: { status: "succeeded", imported: 1 } });
  
    await openScreen("Quotas");
    const quotaDocument = {
      format: "kafkamenu.quotas", version: 1,
      quotas: [{ entity: "user=kafkamenu-smoke", components: fixtureQuota.entity, config_key: fixtureQuota.config_key, value: fixtureQuota.value }],
    };
    const [quotaChooser] = await Promise.all([
      page.waitForEvent("filechooser"),
      page.locator("#screen-actions button", { hasText: /^Import$/ }).click(),
    ]);
    await quotaChooser.setFiles({ name: "kafkamenu-quotas-smoke.json", mimeType: "application/json", buffer: Buffer.from(JSON.stringify(quotaDocument)) });
    await page.locator("#confirm-dialog[open]").getByRole("button", { name: "Import", exact: true }).click();
    await page.locator("#status-text").filter({ hasText: "Imported 1 quota entries" }).waitFor({ timeout: 30000 });
    const quotaDeadline = Date.now() + 30000;
    let quotaImported = false;
    while (!quotaImported && Date.now() < quotaDeadline) {
      const quotaPage = await browserAPI("/api/v1/quotas?page_size=100&filter=kafkamenu-smoke&sort=entity&order=asc", "GET");
      quotaImported = (quotaPage.quotas ?? []).some((item) => item.config_key === fixtureQuota.config_key && item.value === fixtureQuota.value);
      if (!quotaImported) await page.waitForTimeout(250);
    }
    if (!quotaImported) throw new Error("Quota import did not become visible through the broker read model");
    fixtureResults.push({ name: "Quota import", result: { status: "succeeded", imported: 1 } });
  }
  
  async function runMessageReadFixture() {
    const topic = `kafkamenu-smoke-message-${Date.now()}`;
    let created = false;
    try {
      const create = await browserAPI("/api/v1/topics", "POST", { name: topic, partitions: 1, replication_factor: 3, validate_only: false }, crypto.randomUUID());
      const createResult = await waitForDurableOperation(create);
      if (!["succeeded", "reconciled"].includes(createResult.operation?.status)) throw new Error(`message fixture topic create ended in ${createResult.operation?.status}`);
      created = true;
      const value = Buffer.from(JSON.stringify({ fixture: true, count: 15, nested: { state: null } })).toString("base64");
      const produced = await browserAPI("/api/v1/messages", "POST", { topic, partition: 0, value_base64: value }, crypto.randomUUID());
      const produceResult = await waitForDurableOperation(produced.result);
      if (!["succeeded", "reconciled"].includes(produceResult.operation?.status)) throw new Error(`message fixture produce ended in ${produceResult.operation?.status}`);
      const directRead = await browserAPI(`/api/v1/messages?topic=${encodeURIComponent(topic)}&partition=0&start=offset&offset=${produced.offset}&limit=1&max_bytes=10485760&decode=json`, "GET");
      if (!(directRead.messages ?? []).some((item) => item.offset === produced.offset)) throw new Error(`produced message is not directly readable: ${JSON.stringify(directRead)}`);
  
      await page.goto(new URL("/#/messages", baseURL).toString(), { waitUntil: "domcontentloaded" });
      await page.locator("#navigation .nav-button.active").filter({ hasText: "Topics & Messages" }).waitFor({ timeout: 30000 });
      await page.locator("#message-key-mode").selectOption("base64");
      await page.locator("#message-value-mode").selectOption("pretty-json");
      const topicSelector = page.locator("#resource-select");
      await topicSelector.locator(`option[value="${topic}"]`).waitFor({ state: "attached", timeout: 30000 });
      const [listResponse] = await Promise.all([
        page.waitForResponse((response) => response.url().includes("/api/v1/messages?") && response.url().includes(`topic=${encodeURIComponent(topic)}`) && response.url().includes("limit=50")),
        topicSelector.evaluate((select, selectedTopic) => {
          select.value = selectedTopic;
          select.dispatchEvent(new Event("change", { bubbles: true }));
        }, topic),
      ]);
      const listPayload = await listResponse.json();
      if (!listResponse.ok() || listPayload.error_message || !(listPayload.messages ?? []).some((item) => item.offset === produced.offset)) {
        throw new Error(`Messages screen list did not include produced offset ${produced.offset}: HTTP ${listResponse.status()} ${JSON.stringify(listPayload)}`);
      }
      const row = page.locator("#topics-body tr").filter({ has: page.locator("td:nth-child(2)", { hasText: new RegExp(`^${produced.offset}$`) }) });
      await row.waitFor({ timeout: 30000 });
      const valueButton = row.locator('[data-message-field="value"]');
      await Promise.all([
        page.waitForRequest((request) => request.url().includes("/api/v1/messages?") && request.url().includes("limit=1") && request.url().includes("max_bytes=10485760")),
        valueButton.click(),
      ]);
      const expanded = page.locator("#topics-body .message-expanded-row");
      await expanded.locator(".json-key").filter({ hasText: /"fixture"/ }).waitFor({ timeout: 30000 });
      const payloadLayout = await expanded.evaluate((element) => {
        const cell = element.querySelector("td");
        const payload = element.querySelector(".message-inline-payload");
        const content = element.querySelector(".message-payload");
        if (!cell || !payload || !content) return null;
        const style = getComputedStyle(content);
        return {
          cellWidth: cell.getBoundingClientRect().width,
          payloadWidth: payload.getBoundingClientRect().width,
          whiteSpace: style.whiteSpace,
          overflowWrap: style.overflowWrap,
        };
      });
      if (!payloadLayout || payloadLayout.payloadWidth < payloadLayout.cellWidth - 40) {
        throw new Error(`expanded payload does not use the row width: ${JSON.stringify(payloadLayout)}`);
      }
      if (payloadLayout.whiteSpace !== "pre-wrap" || payloadLayout.overflowWrap !== "anywhere") {
        throw new Error(`expanded payload does not wrap long text: ${JSON.stringify(payloadLayout)}`);
      }
      const tokenCounts = {
        keys: await expanded.locator(".json-key").count(),
        booleans: await expanded.locator(".json-boolean").count(),
        numbers: await expanded.locator(".json-number").count(),
        nulls: await expanded.locator(".json-null").count(),
      };
      if (Object.values(tokenCounts).some((count) => count < 1)) throw new Error(`JSON color tokens are incomplete: ${JSON.stringify(tokenCounts)}`);
      if (await page.locator("#details-list .json-key").count()) throw new Error("right details pane rendered JSON instead of Base64");
      await page.locator("#details-list dt").filter({ hasText: "Value · Base64" }).waitFor({ state: "attached", timeout: 5000 });
      let displayModeReads = 0;
      const countMessageReads = (request) => {
        if (request.url().includes("/api/v1/messages?")) displayModeReads += 1;
      };
      page.on("request", countMessageReads);
      await page.locator("#message-value-mode").selectOption("hex");
      await expanded.locator(".message-payload").filter({ hasText: /^7b/ }).waitFor({ timeout: 5000 });
      await page.locator("#message-value-mode").selectOption("pretty-json");
      await page.waitForTimeout(300);
      page.off("request", countMessageReads);
      if (displayModeReads !== 0) throw new Error(`display mode switch repeated message reads: ${displayModeReads}`);
      if (!(await row.evaluate((element) => element.classList.contains("selected")))) throw new Error("display mode switch lost the selected message row");
      const refreshStartedAt = await page.locator("html").getAttribute("data-session-refresh-last-started-at");
      const refreshFinishedAt = await page.locator("html").getAttribute("data-session-refresh-last-finished-at");
      await page.waitForFunction((previous) => document.documentElement.dataset.sessionRefreshLastStartedAt !== previous, refreshStartedAt, { timeout: 10000 });
      await page.waitForFunction((previous) => document.documentElement.dataset.sessionRefreshLastFinishedAt !== previous, refreshFinishedAt, { timeout: 10000 });
      if (!(await row.evaluate((element) => element.classList.contains("selected"))) || !(await expanded.isVisible())) {
        throw new Error("watcher refresh lost the selected or expanded message");
      }
      let inlineControlReads = 0;
      const countInlineReads = (request) => { if (request.url().includes("/api/v1/messages?")) inlineControlReads += 1; };
      page.on("request", countInlineReads);
      const heading = expanded.locator(".message-expanded-heading");
      await heading.click();
      await heading.filter({ hasText: "Text" }).waitFor({ timeout: 5000 });
      await heading.click();
      await heading.filter({ hasText: "Base64" }).waitFor({ timeout: 5000 });
      await heading.click();
      await heading.filter({ hasText: "Pretty JSON" }).waitFor({ timeout: 5000 });
      const storedMode = await page.evaluate(() => localStorage.getItem("kafkamenu.message.value-display-mode"));
      if (storedMode !== "pretty-json") throw new Error(`inline display preference was not saved: ${storedMode}`);
      await valueButton.click();
      await expanded.waitFor({ state: "detached", timeout: 5000 });
      await valueButton.click();
      await expanded.waitFor({ state: "visible", timeout: 5000 });
      await page.waitForTimeout(200);
      page.off("request", countInlineReads);
      if (inlineControlReads !== 0) throw new Error(`inline format/toggle controls repeated message reads: ${inlineControlReads}`);
      fixtureResults.push({ name: "Selected message read", result: { status: "succeeded", partition: 0, offset: produced.offset, token_counts: tokenCounts, display_mode_reads: displayModeReads, inline_control_reads: inlineControlReads, watcher_selection_stable: true, preference_saved: true } });
    } finally {
      if (created) {
        const deletion = await cleanupAPI(`/api/v1/topics/${encodeURIComponent(topic)}`, "DELETE", { confirm_topic: topic }, crypto.randomUUID());
        if (deletion.ok) {
          const terminal = await waitForDurableOperation(deletion.payload).catch((error) => ({ operation: { status: "failed", error_message: String(error) } }));
          if (!["succeeded", "reconciled"].includes(terminal.operation?.status)) fixtureCleanupErrors.push(`message fixture topic cleanup ended in ${terminal.operation?.status}`);
        } else {
          fixtureCleanupErrors.push(`message fixture topic cleanup HTTP ${deletion.status}`);
        }
      }
    }
  }
  
  async function runConsumerGroupMutationFixtures() {
    const preview = await browserAPI(`/api/v1/consumer-groups/${encodeURIComponent(fixtureInactiveGroup)}/offset-reset/preview`, "POST", {
      topic: fixtureConsumerTopic,
      partitions: [0],
      mode: "latest",
    });
    fixtureResults.push({
      name: "Consumer offset reset",
      result: await waitForDurableOperation(await browserAPI(`/api/v1/consumer-groups/${encodeURIComponent(fixtureInactiveGroup)}/offset-reset/apply`, "POST", {
        preview_token: preview.preview_token,
        confirmation: preview.confirmation,
      }, crypto.randomUUID())),
    });
    fixtureResults.push({
      name: "Consumer offset delete",
      result: await waitForDurableOperation(await browserAPI(`/api/v1/consumer-groups/${encodeURIComponent(fixtureInactiveGroup)}/offset`, "DELETE", {
        topic: fixtureConsumerTopic,
        partition: 0,
        confirmation: `DELETE OFFSET ${fixtureInactiveGroup} ${fixtureConsumerTopic}:0`,
      }, crypto.randomUUID())),
    });
    fixtureResults.push({
      name: "Consumer static member remove",
      result: await waitForDurableOperation(await browserAPI(`/api/v1/consumer-groups/${encodeURIComponent(fixtureStaticGroup)}/members/remove`, "POST", {
        group_instance_ids: [fixtureStaticMember],
        confirmation: `REMOVE MEMBERS ${fixtureStaticGroup}:${fixtureStaticMember}`,
      }, crypto.randomUUID())),
    });
    fixtureResults.push({
      name: "Consumer group delete",
      result: await waitForDurableOperation(await browserAPI(`/api/v1/consumer-groups/${encodeURIComponent(fixtureInactiveGroup)}`, "DELETE", {
        confirmation: `DELETE GROUP ${fixtureInactiveGroup}`,
      }, crypto.randomUUID())),
    });
  }
  
  async function runConsumerGroupRestartFixture() {
    const preview = await browserAPI(`/api/v1/consumer-groups/${encodeURIComponent(fixtureInactiveGroup)}/offset-reset/preview`, "POST", {
      topic: fixtureConsumerTopic,
      partitions: [0],
      mode: "latest",
    });
    const submitted = await browserAPI(`/api/v1/consumer-groups/${encodeURIComponent(fixtureInactiveGroup)}/offset-reset/apply`, "POST", {
      preview_token: preview.preview_token,
      confirmation: preview.confirmation,
    }, crypto.randomUUID());
    await waitForExternalRestart({ submitted, restartBarrierDir, page, baseURL, ensureRootSession, operationLabel: "consumer offset reset" });
    fixtureResults.push({ name: "Consumer offset reset restart", result: await waitForDurableOperation(submitted, 60000) });
  }
  
  async function runSCRAMMutationFixture() {
    const upsert = await browserAPI("/api/v1/scram", "POST", {
      user: "kafkamenu-smoke",
      mechanism: "SCRAM-SHA-256",
      iterations: 4096,
      password_base64: "c21va2UtcGFzc3dvcmQ=",
    }, crypto.randomUUID());
    if (upsert.status === "failed") {
      const codes = (upsert.targets ?? []).map((target) => target.error?.code).filter(Boolean);
      if (codes.length === 0 || codes.some((code) => code !== "unsupported_by_cluster")) {
        throw new Error(`SCRAM failed without the expected unsupported_by_cluster result: ${JSON.stringify(upsert)}`);
      }
      fixtureResults.push({ name: "SCRAM", result: upsert });
      return;
    }
    let confirmedUpsert = upsert;
    if (upsert.status === "outcome_unknown") {
      const deadline = Date.now() + 30000;
      let found = false;
      while (!found && Date.now() < deadline) {
        const response = await browserAPI("/api/v1/scram?page_size=100&filter=kafkamenu-smoke&sort=user&order=asc", "GET");
        found = (response.credentials ?? []).some((item) => item.user === "kafkamenu-smoke" && item.mechanism === "SCRAM-SHA-256");
        if (!found) await page.waitForTimeout(250);
      }
      if (!found) {
        fixtureResults.push({ name: "SCRAM", result: { ...upsert, metadata_absent_after_timeout: true } });
        return;
      }
      confirmedUpsert = { ...upsert, status: "reconciled", outcome_unknown_confirmed_by_metadata: true };
    }
    if (confirmedUpsert.status !== "succeeded" && confirmedUpsert.status !== "reconciled") throw new Error(`SCRAM upsert ended in ${confirmedUpsert.status || "an unknown status"}`);
    fixtureResults.push({ name: "SCRAM", result: confirmedUpsert });
    const deletion = await browserAPI("/api/v1/scram", "DELETE", {
      user: "kafkamenu-smoke",
      mechanism: "SCRAM-SHA-256",
      confirmation: "kafkamenu-smoke:SCRAM-SHA-256",
    }, crypto.randomUUID());
    fixtureResults.push({ name: "SCRAM delete", result: deletion });
  }

  return { waitForBarrierFile, runBrokerConfigMutationFixture, runTopicMessageLifecycleFixture, cleanupMutationFixtures, runTransferImportFixtures, runMessageReadFixture, runConsumerGroupMutationFixtures, runConsumerGroupRestartFixture, runSCRAMMutationFixture };
}
