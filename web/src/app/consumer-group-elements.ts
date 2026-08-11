import { requiredElement } from "./dom-query";

export const consumerGroupElements = {
  consumerGroupDialog: requiredElement("#consumer-group-dialog", HTMLDialogElement),
  consumerGroupForm: requiredElement("#consumer-group-form", HTMLFormElement),
  consumerGroupTitle: requiredElement("#consumer-group-title", HTMLElement),
  consumerGroupContext: requiredElement("#consumer-group-context", HTMLDListElement),
  consumerGroupResetFields: requiredElement("#consumer-group-reset-fields", HTMLElement),
  consumerGroupResetTopic: requiredElement("#consumer-group-reset-topic", HTMLSelectElement),
  consumerGroupResetMode: requiredElement("#consumer-group-reset-mode", HTMLSelectElement),
  consumerGroupResetOffsetField: requiredElement("#consumer-group-reset-offset-field", HTMLElement),
  consumerGroupResetOffset: requiredElement("#consumer-group-reset-offset", HTMLInputElement),
  consumerGroupResetTimestampField: requiredElement("#consumer-group-reset-timestamp-field", HTMLElement),
  consumerGroupResetTimestamp: requiredElement("#consumer-group-reset-timestamp", HTMLInputElement),
  consumerGroupResetPartitions: requiredElement("#consumer-group-reset-partitions", HTMLElement),
  consumerGroupResetPreview: requiredElement("#consumer-group-reset-preview", HTMLElement),
  consumerGroupTargets: requiredElement("#consumer-group-targets", HTMLElement),
  consumerGroupConfirm: requiredElement("#consumer-group-confirm", HTMLInputElement),
  consumerGroupError: requiredElement("#consumer-group-error", HTMLElement),
  consumerGroupCancel: requiredElement("#consumer-group-cancel", HTMLButtonElement),
  consumerGroupPreviewButton: requiredElement("#consumer-group-preview", HTMLButtonElement),
  consumerGroupApply: requiredElement("#consumer-group-apply", HTMLButtonElement),
};
