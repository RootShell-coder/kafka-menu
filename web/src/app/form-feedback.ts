export function clearFormFeedback(element: HTMLElement): void {
  element.textContent = "";
  element.classList.remove("success");
}

export function showFormError(element: HTMLElement, message: string): void {
  element.textContent = message;
  element.classList.remove("success");
}

export function showFormSuccess(element: HTMLElement, message: string): void {
  element.textContent = message;
  element.classList.add("success");
}
