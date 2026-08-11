export interface SchemaEditorElements {
  dialog: HTMLDialogElement; form: HTMLFormElement; title: HTMLElement;
  subject: HTMLInputElement; type: HTMLSelectElement; source: HTMLTextAreaElement;
  highlight: HTMLElement; lines: HTMLElement; references: HTMLElement;
  advanced: HTMLElement;
  addReference: HTMLButtonElement; format: HTMLButtonElement; diagnostics: HTMLElement;
  confirmationLabel: HTMLElement; confirmation: HTMLInputElement;
  preview: HTMLButtonElement; submit: HTMLButtonElement; cancel: HTMLButtonElement;
}

export function createSchemaEditorDialog(): SchemaEditorElements {
  const dialog = document.createElement("dialog"); dialog.className = "editor-dialog schema-editor-dialog";
  dialog.innerHTML = `<form method="dialog" class="editor-form schema-editor-form">
    <header><div><h2 data-title>Register schema</h2><p>Validate syntax and compatibility before registering a version.</p></div></header>
    <div class="form-grid two-column"><label><span>Subject</span><input name="subject" maxlength="512" required autocomplete="off"></label><label><span>Schema type</span><select name="schema-type"><option value="AVRO">Avro</option><option value="JSON">JSON Schema</option><option value="PROTOBUF">Protobuf</option></select></label></div>
    <div class="schema-editor-toolbar"><button type="button" data-format>Format</button><span data-position>Line 1, column 1</span></div>
    <div class="schema-code-editor"><pre class="schema-line-numbers" aria-hidden="true">1</pre><div class="schema-code-layer"><pre data-highlight aria-hidden="true"></pre><textarea name="schema-source" aria-label="Schema source" spellcheck="false" autocapitalize="off" autocomplete="off" required></textarea></div></div>
    <fieldset><legend>References</legend><div data-references class="schema-reference-list"></div><button type="button" data-add-reference>Add reference</button></fieldset>
    <section data-advanced class="schema-advanced-options"></section>
    <section data-diagnostics class="schema-diagnostics" aria-live="polite">Preview syntax and compatibility before registering.</section>
    <label><span data-confirmation-label>Type exactly after preview</span><input name="confirmation" autocomplete="off"></label>
    <footer class="dialog-actions"><button type="button" data-cancel>Cancel</button><button type="button" data-preview>Preview</button><button type="submit" class="primary" disabled>Register version</button></footer>
  </form>`;
  document.body.append(dialog);
  const find = <T extends Element>(selector: string): T => dialog.querySelector<T>(selector)!;
  return { dialog, form: find("form"), title: find("[data-title]"), subject: find('[name="subject"]'), type: find('[name="schema-type"]'), source: find('[name="schema-source"]'), highlight: find("[data-highlight]"), lines: find(".schema-line-numbers"), references: find("[data-references]"), advanced: find("[data-advanced]"), addReference: find("[data-add-reference]"), format: find("[data-format]"), diagnostics: find("[data-diagnostics]"), confirmationLabel: find("[data-confirmation-label]"), confirmation: find('[name="confirmation"]'), preview: find("[data-preview]"), submit: find('[type="submit"]'), cancel: find("[data-cancel]") };
}
