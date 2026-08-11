import { elements } from "./dom";

export interface ConfirmDangerOptions {
  title: string;
  message: string;
  confirmLabel?: string;
  requiredText?: string;
}

let cancelActiveConfirmation: (() => void) | null = null;

export function confirmDangerAction(options: ConfirmDangerOptions): Promise<boolean> {
  if (cancelActiveConfirmation) {
    cancelActiveConfirmation();
  }

  elements.confirmTitle.textContent = options.title;
  elements.confirmMessage.textContent = options.message;
  elements.confirmSubmit.textContent = options.confirmLabel ?? "Confirm";
  elements.confirmSubmit.disabled = Boolean(options.requiredText);
  elements.confirmDialog.returnValue = "";

  let confirmationField: HTMLLabelElement | null = null;
  if (options.requiredText) {
    confirmationField = document.createElement("label");
    confirmationField.textContent = `Type exactly: ${options.requiredText}`;
    const input = document.createElement("input");
    input.autocomplete = "off";
    input.addEventListener("input", () => { elements.confirmSubmit.disabled = input.value !== options.requiredText; });
    confirmationField.append(input);
    elements.confirmMessage.after(confirmationField);
  }

  return new Promise((resolve) => {
    const cleanup = () => {
      elements.confirmDialog.removeEventListener("close", handleClose);
      elements.confirmCancel.removeEventListener("click", handleCancel);
      cancelActiveConfirmation = null;
      confirmationField?.remove();
      elements.confirmSubmit.disabled = false;
    };

    const finish = (confirmed: boolean) => {
      cleanup();
      resolve(confirmed);
    };

    const handleClose = () => {
      finish(elements.confirmDialog.returnValue === "confirm");
    };

    const handleCancel = () => {
      elements.confirmDialog.close("cancel");
    };

    cancelActiveConfirmation = () => {
      if (elements.confirmDialog.open) {
        elements.confirmDialog.close("cancel");
      } else {
        finish(false);
      }
    };

    elements.confirmDialog.addEventListener("close", handleClose);
    elements.confirmCancel.addEventListener("click", handleCancel);
    elements.confirmDialog.showModal();
    (confirmationField?.querySelector("input") ?? elements.confirmSubmit).focus();
  });
}
