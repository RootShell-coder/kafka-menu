export const mutationCases = [
  ["Topics & Messages", "Create topic"],
  ["Topics & Messages", "Increase partitions"],
  ["Topics & Messages", "Edit configuration"],
  ["Topics & Messages", "Elect preferred leader"],
  ["Topics & Messages", "Elect unclean leader"],
  ["Topics & Messages", "Delete topic"],
  ["Topics & Messages", "Produce"],
  ["Consumer Groups", "Reset offsets"], ["Consumer Groups", "Delete offset"],
  ["Consumer Groups", "Remove static members"], ["Consumer Groups", "Delete group"],
  ["ACLs", "Create ACL"], ["ACLs", "Delete"],
  ["Quotas", "Create quota"], ["Quotas", "Edit"], ["Quotas", "Delete"],
  ["SCRAM", "Create credential"], ["SCRAM", "Replace password"], ["SCRAM", "Delete"],
  ["Reassignments", "Plan reassignment"], ["Reassignments", "Cancel selected"],
  ["Features", "Update feature"],
];

export async function prepareMutationAction(page, screen, action) {
  if (screen !== "Topics & Messages" || action === "Create topic") return;
  const view = ["Increase partitions", "Elect preferred leader", "Elect unclean leader"].includes(action)
    ? "Partitions" : action === "Edit configuration" ? "Configuration" : "Overview";
  await page.locator("#screen-actions button", { hasText: new RegExp(`^${view}$`) }).click();
  await page.locator("#screen-actions button", { hasText: new RegExp(`^${action}$`) }).waitFor({ state: "visible", timeout: 30000 });
}

export async function measureTopicOverrides(dialog, screen, action) {
  if (screen !== "Topics & Messages" || action !== "Create topic") return null;
  return dialog.locator("#topic-config-set").evaluate((textarea) => {
    const label = textarea.closest("label");
    const caption = label?.querySelector("span");
    const range = document.createRange();
    range.selectNodeContents(caption);
    return {
      fieldWidth: Math.round(label?.getBoundingClientRect().width ?? 0),
      inputWidth: Math.round(textarea.getBoundingClientRect().width),
      captionLines: new Set([...range.getClientRects()].map((rect) => Math.round(rect.top))).size,
    };
  });
}
