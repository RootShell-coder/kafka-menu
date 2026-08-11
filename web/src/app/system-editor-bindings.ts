import { closeCertificateDialog, submitCertificateEditor } from "./certificates-edit";
import { closeClusterEditorDialog, submitClusterEditor, updateSASLCredentialVisibility, updateTLSMaterialVisibility } from "./clusters-edit";
import { elements } from "./dom";
import { closeGroupEditorDialog, submitGroupEditor } from "./groups-edit";
import { requestMutationRefresh } from "./session-refresh-watcher";
import { closeKerberosMaterialDialog, submitKerberosMaterial } from "./kerberos-materials-edit";
import { closeRoleEditorDialog, submitRoleEditor } from "./roles-edit";
import { setFormSubmitting } from "./utils";

export function bindSystemEditors(): void {
  elements.groupEditorCancel.addEventListener("click", closeGroupEditorDialog);
  elements.groupEditorForm.addEventListener("submit", async (event) => {
    event.preventDefault();
    setFormSubmitting(elements.groupEditorForm, true);
    try { if (await submitGroupEditor()) requestMutationRefresh(); } finally { setFormSubmitting(elements.groupEditorForm, false); }
  });
  elements.roleEditorCancel.addEventListener("click", closeRoleEditorDialog);
  elements.roleEditorForm.addEventListener("submit", async (event) => {
    event.preventDefault();
    setFormSubmitting(elements.roleEditorForm, true);
    try { if (await submitRoleEditor()) requestMutationRefresh(); } finally { setFormSubmitting(elements.roleEditorForm, false); }
  });
  bindClusterEditor();
  bindMaterialEditors();
}

function bindClusterEditor(): void {
  elements.clusterEditorCancel.addEventListener("click", closeClusterEditorDialog);
  elements.clusterEditorTLS.addEventListener("change", updateTLSMaterialVisibility);
  elements.clusterEditorSASL.addEventListener("change", updateSASLCredentialVisibility);
  elements.clusterEditorKerberosAuthType.addEventListener("change", updateSASLCredentialVisibility);
  elements.clusterEditorForm.addEventListener("submit", async (event) => {
    event.preventDefault();
    setFormSubmitting(elements.clusterEditorForm, true);
    try { if (await submitClusterEditor()) requestMutationRefresh(); } finally { setFormSubmitting(elements.clusterEditorForm, false); }
  });
}

function bindMaterialEditors(): void {
  elements.certificateEditorCancel.addEventListener("click", closeCertificateDialog);
  elements.certificateEditorForm.addEventListener("submit", submitMaterial(elements.certificateEditorForm, submitCertificateEditor));
  elements.kerberosMaterialCancel.addEventListener("click", closeKerberosMaterialDialog);
  elements.kerberosMaterialForm.addEventListener("submit", submitMaterial(elements.kerberosMaterialForm, submitKerberosMaterial));
}

function submitMaterial(form: HTMLFormElement, action: () => Promise<unknown>): (event: SubmitEvent) => Promise<void> {
  return async (event) => {
    event.preventDefault();
    setFormSubmitting(form, true);
    try { await action(); } finally { setFormSubmitting(form, false); }
  };
}
