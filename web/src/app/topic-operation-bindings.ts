import { elements } from "./dom";
import { addDeleteRecordsPartition, closeDeleteRecordsDialog, previewDeleteRecordsBoundaries, submitDeleteRecords, updateDeleteRecordsConfirmation } from "./messages-delete-records";
import { closeMessageProduceDialog, invalidateMessageProducePreview, previewMessageProduce, submitMessageProduce, updateMessageProduceConfirmation, updateMessageProduceMode } from "./messages-produce";
import { deleteProduceTemplate, loadProduceTemplate, refreshProduceTemplates, saveProduceTemplate } from "./message-produce-templates";
import { applyTopicMutation, closeTopicMutationDialog, invalidateTopicPreview, previewTopicMutation, updateTopicMutationApplyState } from "./topics-edit";
import { setFormSubmitting } from "./utils";

export function bindTopicOperationDialogs(): void {
  elements.messageProduceCancel.addEventListener("click", closeMessageProduceDialog);
  elements.messageProduceMode.addEventListener("change", updateMessageProduceMode);
  elements.messageProduceForm.addEventListener("input", (event) => {
    if (event.target === elements.messageProduceConfirm) updateMessageProduceConfirmation();
    else invalidateMessageProducePreview();
  });
  elements.messageProducePreview.addEventListener("click", () => void previewMessageProduce());
  elements.messageProduceTemplateLoad.addEventListener("click", () => loadProduceTemplate(updateMessageProduceMode));
  elements.messageProduceTemplateSave.addEventListener("click", () => saveProduceTemplate(() => undefined));
  elements.messageProduceTemplateDelete.addEventListener("click", () => deleteProduceTemplate(invalidateMessageProducePreview));
  elements.messageProduceTemplate.addEventListener("change", refreshProduceTemplates);
  elements.messageProduceForm.addEventListener("submit", async (event) => {
    event.preventDefault();
    setFormSubmitting(elements.messageProduceForm, true);
    try { await submitMessageProduce(); } finally { setFormSubmitting(elements.messageProduceForm, false); }
  });
  elements.deleteRecordsCancel.addEventListener("click", closeDeleteRecordsDialog);
  elements.deleteRecordsAdd.addEventListener("click", addDeleteRecordsPartition);
  elements.deleteRecordsConfirm.addEventListener("input", updateDeleteRecordsConfirmation);
  elements.deleteRecordsPreviewButton.addEventListener("click", () => void previewDeleteRecordsBoundaries());
  elements.deleteRecordsForm.addEventListener("submit", async (event) => {
    event.preventDefault();
    setFormSubmitting(elements.deleteRecordsForm, true);
    try { await submitDeleteRecords(); } finally { setFormSubmitting(elements.deleteRecordsForm, false); updateDeleteRecordsConfirmation(); }
  });
  elements.topicMutationCancel.addEventListener("click", closeTopicMutationDialog);
  elements.topicMutationForm.addEventListener("input", (event) => {
    if (event.target === elements.topicMutationConfirm) updateTopicMutationApplyState();
    else invalidateTopicPreview();
  });
  elements.topicMutationPreview.addEventListener("click", () => void previewTopicMutation());
  elements.topicMutationForm.addEventListener("submit", async (event) => {
    event.preventDefault();
    setFormSubmitting(elements.topicMutationForm, true);
    try { await applyTopicMutation(); } finally { setFormSubmitting(elements.topicMutationForm, false); updateTopicMutationApplyState(); }
  });
}
