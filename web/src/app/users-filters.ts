import { state } from "./state";

const storageKey = "kafkamenu.users.filters";
let restored = false;

export function restoreUserFilters(): void {
  if (restored) return;
  restored = true;
  try {
    const saved = JSON.parse(sessionStorage.getItem(storageKey) || "{}");
    if (["all", "assigned", "unassigned"].includes(saved.access)) state.userAccessFilter = saved.access;
    if (typeof saved.roleSet === "string") state.userRoleSetFilter = saved.roleSet;
    if (typeof saved.cluster === "string") state.userClusterFilter = saved.cluster;
  } catch {
    sessionStorage.removeItem(storageKey);
  }
}

export function persistUserFilters(): void {
  sessionStorage.setItem(storageKey, JSON.stringify({
    access: state.userAccessFilter,
    roleSet: state.userRoleSetFilter,
    cluster: state.userClusterFilter,
  }));
}
