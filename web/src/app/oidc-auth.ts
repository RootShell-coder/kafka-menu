import { loadOIDCSession, logoutOIDC } from "../api/client";
import { state } from "./state";

export async function refreshOIDCSession(signal?: AbortSignal): Promise<void> {
  state.oidcSessionState = "loading";
  state.oidcSessionError = "";
  try {
    state.oidcSession = await loadOIDCSession(signal);
    state.oidcSessionState = "ready";
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") {
      return;
    }
    state.oidcSession = null;
    state.oidcSessionState = "error";
    state.oidcSessionError = errorMessage(error);
  }
}

export function beginOIDCLogin(): void {
  const loginURL = state.oidcSession?.login_url || "/auth/oidc/login";
  window.location.assign(loginURL);
}

export async function submitOIDCLogout(): Promise<void> {
  state.oidcSessionState = "loading";
  try {
    const response = await logoutOIDC();
    state.oidcSession = response;
    state.oidcSessionState = "ready";
    if (response.logout_url) {
      window.location.assign(response.logout_url);
    }
  } catch (error) {
    state.oidcSessionState = "error";
    state.oidcSessionError = errorMessage(error);
  }
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
