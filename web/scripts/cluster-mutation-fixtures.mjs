import { waitForExternalRestart } from "./restart-barrier.mjs";

export function createClusterMutationFixtures(runtime) {
  const { page, browserAPI, cleanupAPI, waitForDurableOperation, openScreen, ensureRootSession, baseURL, mutationFixtureScope, restartBarrierDir, fixtureResults, fixtureCleanupErrors, fixtureACL, fixtureReassignmentTopic, fixtureCancellationTopic } = runtime;

  async function runReassignmentMutationFixture() {
    await waitForReassignment(fixtureReassignmentTopic, false, 60000);
    const detail = await browserAPI(`/api/v1/topics/${encodeURIComponent(fixtureReassignmentTopic)}`, "GET");
    const partition = detail.topic?.partitions?.find((item) => item.id === 0);
    if (!partition || !Array.isArray(partition.replicas) || partition.replicas.length === 0) {
      throw new Error(`reassignment fixture has no partition 0 replicas: ${JSON.stringify(detail.topic)}`);
    }
    let targetReplicas;
    if (partition.replicas.length > 1) {
      targetReplicas = [...partition.replicas.slice(1), partition.replicas[0]];
    } else {
      const brokers = await browserAPI("/api/v1/brokers", "GET");
      const replacement = brokers.brokers?.map((broker) => broker.id).find((id) => id !== partition.replicas[0]);
      if (replacement === undefined) throw new Error("reassignment fixture requires a second connected broker");
      targetReplicas = [replacement];
    }
    const preview = await browserAPI("/api/v1/reassignments/preview", "POST", {
      topic: fixtureReassignmentTopic,
      changes: [{ partition: 0, target_replicas: targetReplicas }],
    });
    const submitted = await browserAPI("/api/v1/reassignments/start", "POST", {
      preview_token: preview.preview_token,
      confirm_topic: fixtureReassignmentTopic,
    }, crypto.randomUUID());
    if (mutationFixtureScope === "reassignment-restart") {
      await waitForExternalRestart({ submitted, restartBarrierDir, page, baseURL, ensureRootSession, operationLabel: "reassignment" });
    }
    fixtureResults.push({ name: "Partition reassignment", result: await waitForDurableOperation(submitted, 60000) });
  }
  
  async function waitForReassignment(topic, active, timeoutMs = 30000) {
    const deadline = Date.now() + timeoutMs;
    let found = false;
    while (Date.now() < deadline) {
      const response = await browserAPI(`/api/v1/reassignments?page_size=100&filter=${encodeURIComponent(topic)}`, "GET");
      found = (response.reassignments ?? []).some((item) => item.topic === topic && item.partition === 0);
      if (found === active) return;
      await page.waitForTimeout(250);
    }
    throw new Error(`reassignment ${topic}:0 did not become ${active ? "active" : "inactive"} after ${timeoutMs}ms`);
  }
  
  async function waitForReassignmentProgress(topic, timeoutMs = 30000) {
    const deadline = Date.now() + timeoutMs;
    let observed = null;
    while (Date.now() < deadline) {
      const response = await browserAPI(`/api/v1/reassignments?page_size=100&filter=${encodeURIComponent(topic)}`, "GET");
      observed = (response.reassignments ?? []).find((item) => item.topic === topic && item.partition === 0) ?? null;
      if (observed?.progress_available && Number.isInteger(observed.progress_percent) && observed.progress_percent >= 0 && observed.progress_percent <= 99 && observed.estimated_bytes > 0) return observed;
      await page.waitForTimeout(250);
    }
    throw new Error(`reassignment ${topic}:0 produced no bounded progress estimate: ${JSON.stringify(observed)}`);
  }
  
  async function runReassignmentCancellationFixture() {
    await waitForReassignment(fixtureCancellationTopic, false, 60000);
    const detail = await browserAPI(`/api/v1/topics/${encodeURIComponent(fixtureCancellationTopic)}`, "GET");
    const partition = detail.topic?.partitions?.find((item) => item.id === 0);
    if (!partition || partition.replicas?.length !== 1 || partition.replicas[0] !== 1) {
      throw new Error(`throttled progress fixture requires fresh replica assignment [1], got ${JSON.stringify(partition?.replicas ?? null)}; recreate destructive volumes`);
    }
    const preview = await browserAPI("/api/v1/reassignments/preview", "POST", {
      topic: fixtureCancellationTopic,
      changes: [{ partition: 0, target_replicas: [2] }],
    });
    await browserAPI("/api/v1/reassignments/start", "POST", {
      preview_token: preview.preview_token,
      confirm_topic: fixtureCancellationTopic,
    }, crypto.randomUUID());
    await waitForReassignment(fixtureCancellationTopic, true);
    const progress = await waitForReassignmentProgress(fixtureCancellationTopic);
    fixtureResults.push({ name: "Reassignment progress", result: { status: "succeeded", progress_percent: progress.progress_percent, copied_bytes: progress.copied_bytes, estimated_bytes: progress.estimated_bytes } });
    await openScreen("Reassignments");
    const progressRow = page.locator("#topics-body tr").filter({ hasText: fixtureCancellationTopic });
    await progressRow.waitFor({ state: "visible", timeout: 30000 });
    const progressElement = progressRow.locator(".reassignment-progress progress");
    const progressLabel = progressRow.locator(".reassignment-progress span");
    if (await progressElement.count() !== 1 || await progressLabel.textContent() !== `~${progress.progress_percent}%`) {
      throw new Error(`reassignment WebUI progress does not match API estimate ~${progress.progress_percent}%`);
    }
    const renderedValue = await progressElement.getAttribute("value");
    if (renderedValue !== String(progress.progress_percent)) {
      throw new Error(`reassignment WebUI progress value ${renderedValue} does not match API ${progress.progress_percent}`);
    }
    fixtureResults.push({ name: "Reassignment progress WebUI", result: { status: "succeeded", progress_percent: progress.progress_percent } });
    const cancellation = await browserAPI("/api/v1/reassignments/cancel", "POST", {
      topic: fixtureCancellationTopic,
      partitions: [0],
      confirmation: `CANCEL ${fixtureCancellationTopic}:0`,
    }, crypto.randomUUID());
    fixtureResults.push({ name: "Partition reassignment cancel", result: await waitForDurableOperation(cancellation, 60000) });
    await waitForReassignment(fixtureCancellationTopic, false);
  }
  
  async function runPreferredLeaderMutationFixture() {
    let before = await browserAPI(`/api/v1/topics/${encodeURIComponent(fixtureReassignmentTopic)}`, "GET");
    let beforePartition = before.topic?.partitions?.find((item) => item.id === 0);
    if (!beforePartition || beforePartition.replicas?.length < 2) {
      throw new Error(`preferred leadership fixture requires at least two replicas, got ${JSON.stringify(beforePartition ?? null)}`);
    }
    if (beforePartition.leader === beforePartition.replicas[0]) {
      const targetReplicas = [...beforePartition.replicas.slice(1), beforePartition.replicas[0]];
      const preview = await browserAPI("/api/v1/reassignments/preview", "POST", {
        topic: fixtureReassignmentTopic,
        changes: [{ partition: 0, target_replicas: targetReplicas }],
      });
      const submitted = await browserAPI("/api/v1/reassignments/start", "POST", {
        preview_token: preview.preview_token,
        confirm_topic: fixtureReassignmentTopic,
      }, crypto.randomUUID());
      const setup = await waitForDurableOperation(submitted, 60000);
      const setupStatus = setup.operation?.status ?? setup.status;
      if (setupStatus !== "succeeded" && setupStatus !== "reconciled") {
        throw new Error(`preferred leadership setup reassignment ended in ${setupStatus}: ${JSON.stringify(setup)}`);
      }
      await waitForReassignment(fixtureReassignmentTopic, false, 60000);
      before = await browserAPI(`/api/v1/topics/${encodeURIComponent(fixtureReassignmentTopic)}`, "GET");
      beforePartition = before.topic?.partitions?.find((item) => item.id === 0);
    }
    if (!beforePartition || beforePartition.replicas?.length === 0 || beforePartition.leader === beforePartition.replicas[0]) {
      throw new Error(`preferred leadership fixture requires a non-preferred leader, got ${JSON.stringify(beforePartition ?? null)}`);
    }
    const preferred = beforePartition.replicas[0];
    const submitted = await browserAPI("/api/v1/leadership/preferred", "POST", {
      topic: fixtureReassignmentTopic,
      partitions: [0],
      confirmation: `ELECT ${fixtureReassignmentTopic}:0`,
    }, crypto.randomUUID());
    fixtureResults.push({ name: "Preferred leader election", result: await waitForDurableOperation(submitted, 60000) });
    const deadline = Date.now() + 30000;
    let observed = beforePartition.leader;
    while (Date.now() < deadline) {
      const detail = await browserAPI(`/api/v1/topics/${encodeURIComponent(fixtureReassignmentTopic)}`, "GET");
      observed = detail.topic?.partitions?.find((item) => item.id === 0)?.leader;
      if (observed === preferred) return;
      await page.waitForTimeout(250);
    }
    throw new Error(`preferred leader remained ${observed}, expected ${preferred}`);
  }
  
  async function applyClusterFeatureFixture(name, targetLevel, allowDowngrade, label) {
    const preview = await browserAPI("/api/v1/cluster-features/preview", "POST", {
      updates: [{ name, target_level: targetLevel, allow_downgrade: allowDowngrade }],
    });
    const submitted = await browserAPI("/api/v1/cluster-features/apply", "POST", {
      preview_token: preview.preview_token,
      confirmation: preview.confirmation,
    }, crypto.randomUUID());
    const result = await waitForDurableOperation(submitted, 60000);
    fixtureResults.push({ name: label, result });
    const status = result.operation?.status ?? result.status ?? "";
    if (status !== "succeeded" && status !== "reconciled") {
      throw new Error(`${label} ended in ${status || "an unknown status"}: ${JSON.stringify(result.operation ?? result)}`);
    }
    await waitForClusterFeatureLevel(name, targetLevel);
  }
  
  async function waitForClusterFeatureLevel(name, targetLevel, timeoutMs = 30000) {
    const deadline = Date.now() + timeoutMs;
    let observed = null;
    while (Date.now() < deadline) {
      const levels = await browserAPI("/api/v1/cluster-features", "GET");
      const feature = (levels.features ?? []).find((item) => item.name === name);
      observed = feature?.finalized ? feature.finalized_max : 0;
      if (observed === targetLevel) return;
      await page.waitForTimeout(250);
    }
    throw new Error(`cluster feature ${name} remained at level ${observed ?? "unknown"}, expected ${targetLevel}`);
  }
  
  function reversibleClusterFeature(features) {
    return features
      .filter((item) => item.name !== "metadata.version" && item.finalized && item.finalized_max >= 2 && item.supported_min === 0)
      .sort((left, right) => left.name.localeCompare(right.name))[0];
  }

  async function runClusterFeatureBatchFixture(feature, metadata, metadataTarget) {
    const target = feature.finalized_max - 1;
    const preview = await browserAPI("/api/v1/cluster-features/preview", "POST", {
      updates: [
        { name: feature.name, target_level: target, allow_downgrade: true },
        { name: metadata.name, target_level: metadataTarget, allow_downgrade: true },
      ],
    });
    const submitted = await browserAPI("/api/v1/cluster-features/apply", "POST", {
      preview_token: preview.preview_token,
      confirmation: preview.confirmation,
    }, crypto.randomUUID());
    const result = await waitForDurableOperation(submitted, 60000);
    const operation = result.operation ?? result;
    if (operation.status !== "succeeded" && operation.status !== "reconciled") {
      throw new Error(`cluster feature batch result is incomplete: ${JSON.stringify(operation)}`);
    }
    await waitForClusterFeatureLevel(feature.name, target);
    await waitForClusterFeatureLevel(metadata.name, metadataTarget);
    fixtureResults.push({ name: "Cluster feature batch downgrade", result });
    await applyClusterFeatureFixture(feature.name, feature.finalized_max, false, "Cluster feature restore after batch downgrade");
  }
  
  async function runClusterFeatureMutationFixtures() {
    const levels = await browserAPI("/api/v1/cluster-features", "GET");
    const feature = reversibleClusterFeature(levels.features ?? []);
    if (!feature) {
      throw new Error(`cluster feature fixture found no reversible non-metadata feature; observed=${JSON.stringify(levels.features ?? [])}. Recreate the destructive Docker profile and Kafka volumes so transaction.version 0..2 is initialized`);
    }
    const metadata = (levels.features ?? []).find((item) => item.name === "metadata.version" && item.finalized && item.finalized_max > item.supported_min);
    if (!metadata) throw new Error("cluster feature fixture requires downgradeable metadata.version");
    // Kafka 4.x permits transaction levels 1 and 2 at newer metadata levels,
    // but deleting its finalization requires metadata.version 24 or older.
    const metadataTarget = feature.name === "transaction.version" ? Math.min(metadata.finalized_max - 1, 24) : metadata.finalized_max - 1;
    const original = feature.finalized_max;
    try {
      await runClusterFeatureBatchFixture(feature, metadata, metadataTarget);
      await applyClusterFeatureFixture(feature.name, original - 1, true, "Cluster feature downgrade");
      await applyClusterFeatureFixture(feature.name, original, false, "Cluster feature upgrade after downgrade");
      await applyClusterFeatureFixture(feature.name, 0, true, "Cluster feature deletion");
      await applyClusterFeatureFixture(feature.name, original, false, "Cluster feature upgrade after deletion");
      await applyClusterFeatureFixture(metadata.name, metadata.finalized_max, false, "Metadata feature restore after feature mutations");
    } finally {
      try {
        const current = await browserAPI("/api/v1/cluster-features", "GET");
        const currentFeature = (current.features ?? []).find((item) => item.name === feature.name);
        if (!currentFeature?.finalized || currentFeature.finalized_max !== original) {
          await applyClusterFeatureFixture(feature.name, original, false, "Cluster feature emergency restore");
        }
        const currentMetadata = (current.features ?? []).find((item) => item.name === metadata.name);
        if (!currentMetadata?.finalized || currentMetadata.finalized_max !== metadata.finalized_max) {
          await applyClusterFeatureFixture(metadata.name, metadata.finalized_max, false, "Metadata feature emergency restore");
        }
      } catch (error) {
        fixtureCleanupErrors.push(`cluster feature restore failed: ${String(error)}`);
      }
    }
  }
  
  async function runReadonlyPolicyFixture() {
    const original = await browserAPI("/api/v1/bootstrap", "GET");
    const originalID = original?.active_cluster?.id;
    const bootstrapServers = String(original?.active_cluster?.bootstrap ?? "").split(",").map((item) => item.trim()).filter(Boolean);
    const clusterDirectory = await browserAPI("/api/v1/clusters", "GET");
    const kafkaVersion = clusterDirectory.clusters?.find((item) => item.id === originalID)?.kafka_version;
    const readonlyID = "kafkamenu-stage15-readonly";
    if (!originalID || bootstrapServers.length === 0 || !kafkaVersion) throw new Error("readonly fixture cannot resolve the active cluster and Kafka version");
  
    const created = await cleanupAPI("/api/v1/clusters", "POST", {
      id: readonlyID,
      name: "Stage 15 read only",
      bootstrap_servers: bootstrapServers,
      kafka_version: kafkaVersion,
      tls_enabled: false,
      sasl_mechanism: "",
      description: "Disposable readonly policy fixture",
      readonly: true,
      enabled: true,
    });
    if (!created.ok) throw new Error(`create readonly cluster: HTTP ${created.status} ${JSON.stringify(created.payload)}`);
  
    let restored = false;
    try {
      const selected = await cleanupAPI(`/api/v1/clusters/${encodeURIComponent(readonlyID)}/select`, "POST");
      if (!selected.ok) throw new Error(`select readonly cluster: HTTP ${selected.status} ${JSON.stringify(selected.payload)}`);
      await page.reload({ waitUntil: "domcontentloaded" });
      await page.locator("#navigation .nav-button").first().waitFor({ state: "attached", timeout: 30000 });
      await page.waitForFunction(() => ["Online", "Offline"].includes(document.querySelector("#context-connection")?.textContent?.trim() ?? ""), null, { timeout: 30000 });
      await openScreen("Topics & Messages");
      const createDisabled = await page.locator("#screen-actions button").filter({ hasText: /^Create topic$/ }).isDisabled();
      if (!createDisabled) throw new Error("readonly cluster left Create topic enabled");
  
      const denied = await cleanupAPI("/api/v1/acls", "POST", { bindings: [fixtureACL] }, crypto.randomUUID());
      if (denied.status !== 403 || denied.payload?.error?.message !== "cluster is marked read-only") {
        throw new Error(`readonly ACL mutation was not denied: HTTP ${denied.status} ${JSON.stringify(denied.payload)}`);
      }
      fixtureResults.push({ name: "Readonly policy", result: { status: "succeeded", ui_disabled: true, api_status: denied.status } });
    } finally {
      const selected = await cleanupAPI(`/api/v1/clusters/${encodeURIComponent(originalID)}/select`, "POST");
      restored = selected.ok;
      if (restored) {
        await page.reload({ waitUntil: "domcontentloaded" });
        await page.locator("#navigation .nav-button").first().waitFor({ state: "attached", timeout: 30000 });
      }
      const deleted = await cleanupAPI(`/api/v1/clusters/${encodeURIComponent(readonlyID)}`, "DELETE");
      if (!restored || !deleted.ok) {
        fixtureCleanupErrors.push(`readonly fixture cleanup failed: restore=${selected.status} delete=${deleted.status}`);
      }
    }
  }
  
  async function runUnsupportedCompatibilityFixture() {
    const original = await browserAPI("/api/v1/bootstrap", "GET");
    const originalID = original?.active_cluster?.id;
    const bootstrapServers = String(original?.active_cluster?.bootstrap ?? "").split(",").map((item) => item.trim()).filter(Boolean);
    const unsupportedID = "kafkamenu-stage15-unsupported";
    if (!originalID || bootstrapServers.length === 0) throw new Error("unsupported fixture cannot resolve the active cluster");
  
    const created = await cleanupAPI("/api/v1/clusters", "POST", {
      id: unsupportedID,
      name: "Stage 15 compatibility ceiling",
      bootstrap_servers: bootstrapServers,
      kafka_version: "2.3.0",
      tls_enabled: false,
      sasl_mechanism: "",
      description: "Disposable unsupported-operation fixture",
      readonly: false,
      enabled: true,
    });
    if (!created.ok) throw new Error(`create unsupported cluster: HTTP ${created.status} ${JSON.stringify(created.payload)}`);
  
    let restored = false;
    try {
      const selected = await cleanupAPI(`/api/v1/clusters/${encodeURIComponent(unsupportedID)}/select`, "POST");
      if (!selected.ok) throw new Error(`select unsupported cluster: HTTP ${selected.status} ${JSON.stringify(selected.payload)}`);
      await page.reload({ waitUntil: "domcontentloaded" });
      await page.locator("#navigation .nav-button").first().waitFor({ state: "attached", timeout: 30000 });
      await page.waitForFunction(() => ["Online", "Offline"].includes(document.querySelector("#context-connection")?.textContent?.trim() ?? ""), null, { timeout: 30000 });
      await openScreen("Reassignments");
      await page.waitForFunction(() => {
        const button = [...document.querySelectorAll("#screen-actions button")].find((item) => item.textContent?.trim() === "Plan reassignment");
        return button instanceof HTMLButtonElement && button.disabled;
      }, null, { timeout: 30000 });
  
      const denied = await cleanupAPI("/api/v1/reassignments/preview", "POST", {
        topic: fixtureReassignmentTopic,
        changes: [{ partition: 0, target_replicas: [1, 2, 3] }],
      });
      if (denied.status !== 409 || denied.payload?.error?.code !== "unsupported_by_cluster") {
        throw new Error(`compatibility-ceiling mutation was not rejected: HTTP ${denied.status} ${JSON.stringify(denied.payload)}`);
      }
      fixtureResults.push({ name: "Unsupported compatibility ceiling", result: { status: "succeeded", ui_disabled: true, api_status: denied.status, api_code: denied.payload.error.code } });
    } finally {
      const selected = await cleanupAPI(`/api/v1/clusters/${encodeURIComponent(originalID)}/select`, "POST");
      restored = selected.ok;
      if (restored) {
        await page.reload({ waitUntil: "domcontentloaded" });
        await page.locator("#navigation .nav-button").first().waitFor({ state: "attached", timeout: 30000 });
      }
      const deleted = await cleanupAPI(`/api/v1/clusters/${encodeURIComponent(unsupportedID)}`, "DELETE");
      if (!restored || !deleted.ok) {
        fixtureCleanupErrors.push(`unsupported fixture cleanup failed: restore=${selected.status} delete=${deleted.status}`);
      }
    }
  }

  return { runReassignmentMutationFixture, runReassignmentCancellationFixture, runPreferredLeaderMutationFixture, runClusterFeatureMutationFixtures, runReadonlyPolicyFixture, runUnsupportedCompatibilityFixture };
}
