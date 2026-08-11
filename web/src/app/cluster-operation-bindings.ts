import { closeClusterFeatureUpdateDialog, invalidateClusterFeaturePreview, previewClusterFeatureUpdate, submitClusterFeatureUpdate, updateClusterFeatureApplyState, updateClusterFeatureDirection } from "./cluster-features-edit";
import { closeConsumerGroupMutationDialog, invalidateConsumerGroupPreview, previewSelectedConsumerOffsets, submitConsumerGroupMutation, updateConsumerGroupMutationState, updateConsumerGroupResetFields, updateConsumerGroupResetTopic } from "./consumer-groups-edit";
import { elements } from "./dom";
import { closePreferredLeaderDialog, submitPreferredLeaderElection, updatePreferredLeaderState } from "./leadership-edit";
import { addReassignmentChange, closeReassignmentCancelDialog, closeReassignmentPlanDialog, loadReassignmentChoices, previewReassignmentPlan, submitReassignmentCancel, submitReassignmentPlan, updateReassignmentPlanState } from "./reassignments-edit";
import { closeUncleanLeaderDialog, submitUncleanLeaderElection, updateUncleanLeaderState } from "./unclean-leadership-edit";
import { setFormSubmitting } from "./utils";

export function bindClusterOperationDialogs(): void {
  bindReassignments();
  bindLeadership();
  bindFeatures();
  bindConsumerGroups();
}

function bindReassignments(): void {
  elements.reassignmentPlanCancel.addEventListener("click", closeReassignmentPlanDialog);
  elements.reassignmentPlanAdd.addEventListener("click", addReassignmentChange);
  elements.reassignmentPlanTopic.addEventListener("change", () => void loadReassignmentChoices());
  elements.reassignmentPlanConfirm.addEventListener("input", updateReassignmentPlanState);
  elements.reassignmentPlanPreviewButton.addEventListener("click", () => void previewReassignmentPlan());
  elements.reassignmentPlanForm.addEventListener("submit", async (event) => { event.preventDefault(); await submitReassignmentPlan(); });
  elements.reassignmentCancelClose.addEventListener("click", closeReassignmentCancelDialog);
  elements.reassignmentCancelForm.addEventListener("submit", async (event) => { event.preventDefault(); await submitReassignmentCancel(); });
}

function bindLeadership(): void {
  elements.preferredLeaderCancel.addEventListener("click", closePreferredLeaderDialog);
  elements.preferredLeaderConfirm.addEventListener("input", updatePreferredLeaderState);
  elements.preferredLeaderForm.addEventListener("submit", async (event) => { event.preventDefault(); await submitPreferredLeaderElection(); });
  elements.uncleanLeaderCancel.addEventListener("click", closeUncleanLeaderDialog);
  elements.uncleanLeaderConfirm.addEventListener("input", updateUncleanLeaderState);
  elements.uncleanLeaderForm.addEventListener("submit", async (event) => {
    event.preventDefault();
    setFormSubmitting(elements.uncleanLeaderForm, true);
    try { await submitUncleanLeaderElection(); } finally { setFormSubmitting(elements.uncleanLeaderForm, false); updateUncleanLeaderState(); }
  });
}

function bindFeatures(): void {
  elements.clusterFeatureCancel.addEventListener("click", closeClusterFeatureUpdateDialog);
  elements.clusterFeatureTarget.addEventListener("input", updateClusterFeatureDirection);
  elements.clusterFeatureDowngrade.addEventListener("change", invalidateClusterFeaturePreview);
  elements.clusterFeatureConfirm.addEventListener("input", updateClusterFeatureApplyState);
  elements.clusterFeaturePreviewButton.addEventListener("click", () => void previewClusterFeatureUpdate());
  elements.clusterFeatureForm.addEventListener("submit", async (event) => { event.preventDefault(); await submitClusterFeatureUpdate(); });
}

function bindConsumerGroups(): void {
  elements.consumerGroupCancel.addEventListener("click", closeConsumerGroupMutationDialog);
  elements.consumerGroupResetMode.addEventListener("change", updateConsumerGroupResetFields);
  elements.consumerGroupResetTopic.addEventListener("change", updateConsumerGroupResetTopic);
  elements.consumerGroupResetOffset.addEventListener("input", invalidateConsumerGroupPreview);
  elements.consumerGroupResetTimestamp.addEventListener("input", invalidateConsumerGroupPreview);
  elements.consumerGroupConfirm.addEventListener("input", updateConsumerGroupMutationState);
  elements.consumerGroupPreviewButton.addEventListener("click", () => void previewSelectedConsumerOffsets());
  elements.consumerGroupForm.addEventListener("submit", async (event) => {
    event.preventDefault();
    setFormSubmitting(elements.consumerGroupForm, true);
    try { await submitConsumerGroupMutation(); } finally { setFormSubmitting(elements.consumerGroupForm, false); updateConsumerGroupMutationState(); }
  });
}
