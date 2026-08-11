import { addACLBindingRow, closeACLCreateDialog, closeACLDeleteDialog, previewSelectedACLDelete, submitACLCreate, submitACLDelete, updateACLDeleteConfirmation } from "./acls-edit";
import { elements } from "./dom";
import { applyQuotaMutation, closeQuotaMutationDialog, invalidateQuotaPreview, previewQuotaMutation, updateQuotaConfirmation, updateQuotaEntityFields } from "./quotas-edit";
import { closeSCRAMMutationDialog, submitSCRAMMutation, updateSCRAMMutation } from "./scram-edit";
import { setFormSubmitting } from "./utils";

export function bindGovernanceOperationDialogs(): void {
  elements.aclCreateCancel.addEventListener("click", closeACLCreateDialog);
  elements.aclCreateAdd.addEventListener("click", addACLBindingRow);
  elements.aclCreateForm.addEventListener("submit", submit(elements.aclCreateForm, submitACLCreate));
  elements.aclDeleteCancel.addEventListener("click", closeACLDeleteDialog);
  elements.aclDeletePreview.addEventListener("click", () => void previewSelectedACLDelete());
  elements.aclDeleteConfirm.addEventListener("input", updateACLDeleteConfirmation);
  elements.aclDeleteForm.addEventListener("submit", submit(elements.aclDeleteForm, submitACLDelete, updateACLDeleteConfirmation));

  elements.quotaMutationCancel.addEventListener("click", closeQuotaMutationDialog);
  elements.quotaEntityKind.addEventListener("change", updateQuotaEntityFields);
  elements.quotaFirstMatch.addEventListener("change", updateQuotaEntityFields);
  elements.quotaSecondMatch.addEventListener("change", updateQuotaEntityFields);
  for (const input of [elements.quotaFirstName, elements.quotaSecondName, elements.quotaConfigKey, elements.quotaValue]) input.addEventListener("input", invalidateQuotaPreview);
  elements.quotaMutationConfirm.addEventListener("input", updateQuotaConfirmation);
  elements.quotaMutationPreview.addEventListener("click", () => void previewQuotaMutation());
  elements.quotaMutationForm.addEventListener("submit", submit(elements.quotaMutationForm, applyQuotaMutation, updateQuotaConfirmation));

  elements.scramMutationCancel.addEventListener("click", closeSCRAMMutationDialog);
  for (const input of [elements.scramUser, elements.scramMechanism, elements.scramIterations]) input.addEventListener("input", updateSCRAMMutation);
  elements.scramMutationForm.addEventListener("submit", submit(elements.scramMutationForm, submitSCRAMMutation));
}

function submit(form: HTMLFormElement, action: () => void | Promise<unknown>, after?: () => void): (event: SubmitEvent) => Promise<void> {
  return async (event) => {
    event.preventDefault();
    setFormSubmitting(form, true);
    try { await action(); } finally { setFormSubmitting(form, false); after?.(); }
  };
}
