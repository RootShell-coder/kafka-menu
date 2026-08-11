import { loadRootSession, loginRoot, logoutRoot, rotateRootPassword } from "../api/client";
import { elements } from "./dom";
import { state } from "./state";

export async function refreshRootSession(signal?: AbortSignal): Promise<void> {
  state.rootSessionState = "loading";
  state.rootSessionError = "";
  try {
    state.rootSession = await loadRootSession(signal);
    state.rootSessionState = "ready";
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") {
      return;
    }
    state.rootSession = null;
    state.rootSessionState = "error";
    state.rootSessionError = errorMessage(error);
  }
}

export async function submitRootLogin(): Promise<boolean> {
  const password = elements.rootPassword.value;
  elements.rootLoginError.textContent = "";
  state.rootSessionState = "loading";
  state.rootSessionError = "";
  try {
    state.rootSession = await loginRoot(password);
    state.rootSessionState = "ready";
    clearRootLoginForm();
    return true;
  } catch (error) {
    state.rootSessionState = "error";
    state.rootSessionError = errorMessage(error);
    elements.rootLoginError.textContent = "Login failed";
    return false;
  }
}

export async function submitRootLogout(): Promise<void> {
  state.rootSessionState = "loading";
  state.rootSessionError = "";
  try {
    state.rootSession = await logoutRoot();
    state.rootSessionState = "ready";
  } catch (error) {
    state.rootSessionState = "error";
    state.rootSessionError = errorMessage(error);
  }
}

export function showRootLoginDialog(): void {
  elements.rootLoginError.textContent = "";
  elements.rootPassword.value = "";
  if (!elements.rootLoginDialog.open) {
    elements.rootLoginDialog.showModal();
  }
  elements.rootPassword.focus();
}

export function closeRootLoginDialog(): void {
  clearRootLoginForm();
  elements.rootLoginDialog.close();
}

export function showRootRotationDialog(): void {
  clearRootRotationForm();
  if (!elements.rootRotateDialog.open) elements.rootRotateDialog.showModal();
  elements.rootCurrentPassword.focus();
}

export function closeRootRotationDialog(): void {
  clearRootRotationForm();
  elements.rootRotateDialog.close();
}

export async function submitRootRotation(): Promise<boolean> {
  elements.rootRotateError.textContent = "";
  if (elements.rootNewPassword.value !== elements.rootConfirmPassword.value) {
    elements.rootRotateError.textContent = "New passwords do not match";
    return false;
  }
  try {
    state.rootSession = await rotateRootPassword(elements.rootCurrentPassword.value, elements.rootNewPassword.value);
    state.rootSessionState = "ready";
    clearRootRotationForm();
    return true;
  } catch (error) {
    elements.rootRotateError.textContent = errorMessage(error);
    return false;
  }
}

function clearRootLoginForm(): void {
  elements.rootPassword.value = "";
  elements.rootLoginError.textContent = "";
}

function clearRootRotationForm(): void {
  elements.rootCurrentPassword.value = "";
  elements.rootNewPassword.value = "";
  elements.rootConfirmPassword.value = "";
  elements.rootRotateError.textContent = "";
}

function errorMessage(error: unknown): string {
  if (error instanceof Error) {
    return error.message;
  }
  return String(error);
}
