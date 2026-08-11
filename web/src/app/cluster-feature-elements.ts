import { requiredElement } from "./dom-query";

export const clusterFeatureElements = {
  clusterFeatureDialog: requiredElement("#cluster-feature-dialog", HTMLDialogElement),
  clusterFeatureForm: requiredElement("#cluster-feature-form", HTMLFormElement),
  clusterFeatureName: requiredElement("#cluster-feature-name", HTMLInputElement),
  clusterFeatureTarget: requiredElement("#cluster-feature-target", HTMLInputElement),
  clusterFeatureDowngrade: requiredElement("#cluster-feature-downgrade", HTMLInputElement),
  clusterFeatureContext: requiredElement("#cluster-feature-context", HTMLDListElement),
  clusterFeaturePreview: requiredElement("#cluster-feature-preview", HTMLElement),
  clusterFeatureConfirm: requiredElement("#cluster-feature-confirm", HTMLInputElement),
  clusterFeatureConfirmRequired: requiredElement("#cluster-feature-confirm-required", HTMLElement),
  clusterFeatureError: requiredElement("#cluster-feature-error", HTMLElement),
  clusterFeatureCancel: requiredElement("#cluster-feature-cancel", HTMLButtonElement),
  clusterFeaturePreviewButton: requiredElement("#cluster-feature-preview-button", HTMLButtonElement),
  clusterFeatureApply: requiredElement("#cluster-feature-apply", HTMLButtonElement),
};
