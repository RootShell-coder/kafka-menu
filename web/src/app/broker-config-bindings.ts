import { applyBrokerConfigChange, closeBrokerConfigEditor, previewBrokerConfigChange, updateBrokerConfigEditor } from "./broker-configs-edit";
import { elements } from "./dom";

export function bindBrokerConfigEditor(): void {
  elements.brokerConfigCancel.addEventListener("click", closeBrokerConfigEditor);
  elements.brokerConfigOperation.addEventListener("change", updateBrokerConfigEditor);
  elements.brokerConfigValue.addEventListener("input", updateBrokerConfigEditor);
  elements.brokerConfigPreview.addEventListener("click", () => void previewBrokerConfigChange());
  elements.brokerConfigForm.addEventListener("submit", (event) => {
    event.preventDefault();
    void applyBrokerConfigChange();
  });
}
