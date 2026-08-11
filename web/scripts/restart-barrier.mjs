import { access, mkdir, writeFile } from "node:fs/promises";
import path from "node:path";

export async function waitForExternalRestart({ submitted, restartBarrierDir, page, baseURL, ensureRootSession, operationLabel }) {
  const operationID = submitted.operation_id ?? submitted.operation?.id ?? "";
  if (!operationID) throw new Error(`${operationLabel} restart fixture returned no operation ID: ${JSON.stringify(submitted)}`);
  await mkdir(restartBarrierDir, { recursive: true });
  await writeFile(path.join(restartBarrierDir, "submitted.json"), JSON.stringify({ operation_id: operationID }, null, 2));
  const resumeFile = path.join(restartBarrierDir, "resume");
  const deadline = Date.now() + 120000;
  while (Date.now() < deadline) {
    try {
      await access(resumeFile);
      break;
    } catch {
      await new Promise((resolve) => setTimeout(resolve, 250));
    }
  }
  try {
    await access(resumeFile);
  } catch {
    throw new Error("timed out waiting for the external application restart signal");
  }

  let lastError;
  while (Date.now() < deadline) {
    try {
      await page.goto(baseURL, { waitUntil: "domcontentloaded", timeout: 10000 });
      await ensureRootSession();
      await page.locator("#navigation .nav-button").first().waitFor({ state: "attached", timeout: 10000 });
      return;
    } catch (error) {
      lastError = error;
      await new Promise((resolve) => setTimeout(resolve, 250));
    }
  }
  throw new Error(`application did not recover after the external restart: ${lastError?.message ?? "unknown navigation error"}`);
}
