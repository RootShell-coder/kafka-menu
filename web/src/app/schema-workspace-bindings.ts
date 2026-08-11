import { lookupSchemaID, navigateToSchema, selectSchemaComparison, selectSchemaVersion, setSchemaViewMode } from "./schema-workspace";
import type { SchemaViewMode } from "./schema-workspace-state";

export function bindSchemaWorkspaceControls(root: HTMLElement): void {
  root.querySelector<HTMLSelectElement>("[data-schema-version]")?.addEventListener("change", (event) => {
    void selectSchemaVersion(Number((event.currentTarget as HTMLSelectElement).value));
  });
  root.querySelector<HTMLSelectElement>("[data-schema-compare]")?.addEventListener("change", (event) => {
    const value = (event.currentTarget as HTMLSelectElement).value;
    void selectSchemaComparison(value ? Number(value) : null);
  });
  for (const button of root.querySelectorAll<HTMLButtonElement>("[data-schema-view]")) button.addEventListener("click", () => {
    setSchemaViewMode(button.dataset.schemaView as SchemaViewMode);
  });
  root.querySelector<HTMLFormElement>("[data-schema-id-form]")?.addEventListener("submit", (event) => {
    event.preventDefault();
    const input = root.querySelector<HTMLInputElement>("[data-schema-id]");
    if (input) void lookupSchemaID(input.value);
  });
  for (const button of root.querySelectorAll<HTMLButtonElement>("[data-schema-subject]")) button.addEventListener("click", () => {
    void navigateToSchema(button.dataset.schemaSubject ?? "", Number(button.dataset.schemaVersion));
  });
}
