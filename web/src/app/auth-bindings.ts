import { closeRootLoginDialog, closeRootRotationDialog, showRootLoginDialog, showRootRotationDialog, submitRootLogin, submitRootLogout, submitRootRotation } from "./auth";
import { elements } from "./dom";
import { beginOIDCLogin, submitOIDCLogout } from "./oidc-auth";
import { render } from "./render";
import { state } from "./state";
import { setFormSubmitting } from "./utils";

export function bindAuthenticationControls(refreshShell: () => Promise<void>): void {
  elements.rootLoginButton.addEventListener("click", showRootLoginDialog);
  elements.rootLoginCancel.addEventListener("click", closeRootLoginDialog);
  elements.rootLoginForm.addEventListener("submit", async (event) => {
    event.preventDefault();
    setFormSubmitting(elements.rootLoginForm, true);
    try {
      if (!await submitRootLogin()) { render(); return; }
      elements.rootLoginDialog.close();
      render();
      void refreshShell();
    } finally { setFormSubmitting(elements.rootLoginForm, false); }
  });
  elements.rootLogoutButton.addEventListener("click", () => void submitRootLogout().then(refreshShell));
  elements.rootRotateButton.addEventListener("click", showRootRotationDialog);
  elements.rootRotateCancel.addEventListener("click", closeRootRotationDialog);
  elements.rootRotateForm.addEventListener("submit", async (event) => {
    event.preventDefault();
    setFormSubmitting(elements.rootRotateForm, true);
    try {
      if (!await submitRootRotation()) return;
      elements.rootRotateDialog.close();
      await refreshShell();
    } finally { setFormSubmitting(elements.rootRotateForm, false); }
  });
  elements.oidcLoginButton.addEventListener("click", beginOIDCLogin);
  elements.oidcLogoutButton.addEventListener("click", () => {
    void submitOIDCLogout().then(() => { if (!state.oidcSession?.logout_url) void refreshShell(); });
  });
}
