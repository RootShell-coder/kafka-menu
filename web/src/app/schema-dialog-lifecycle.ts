export function closeSchemaDialogs(): void {
  document.querySelectorAll<HTMLDialogElement>(".schema-editor-dialog, .schema-management-dialog").forEach((dialog) => {
    if (dialog.open) dialog.close();
    else dialog.remove();
  });
}
