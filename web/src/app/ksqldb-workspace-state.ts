const maxTabs = 20;
const maxDraftBytes = 1 << 20;

export interface KSQLRevision { savedAt: string; sql: string; }
export interface KSQLTab { id: string; title: string; sql: string; savedSQL: string; history: KSQLRevision[]; }
export interface KSQLWorkspaceState { tabs: KSQLTab[]; activeID: string; recordHistory: boolean; }

export function loadKSQLWorkspace(clusterID: string, initialSQL: string): KSQLWorkspaceState {
  const fallback = newWorkspace(initialSQL);
  try {
    const parsed = JSON.parse(sessionStorage.getItem(storageKey(clusterID)) ?? "null") as Partial<KSQLWorkspaceState> | null;
    const tabs = (parsed?.tabs ?? []).slice(0, maxTabs).filter(validTab).map((tab) => ({ ...tab, sql: tab.sql.slice(0, maxDraftBytes), savedSQL: tab.savedSQL.slice(0, maxDraftBytes), history: normalizeHistory(tab.history) }));
    if (!tabs.length) return fallback;
    const activeID = tabs.some((tab) => tab.id === parsed?.activeID) ? parsed!.activeID! : tabs[0].id;
    return { tabs, activeID, recordHistory: parsed?.recordHistory === true };
  } catch { return fallback; }
}

export function saveKSQLWorkspace(clusterID: string, workspace: KSQLWorkspaceState): void {
  sessionStorage.setItem(storageKey(clusterID), JSON.stringify({ tabs: workspace.tabs.slice(0, maxTabs), activeID: workspace.activeID, recordHistory: workspace.recordHistory }));
}

export function migrateKSQLWorkspace(sourceID: string, targetID: string): void {
  const sourceKey = storageKey(sourceID);
  const targetKey = storageKey(targetID);
  if (sourceKey === targetKey || sessionStorage.getItem(targetKey) !== null) return;
  const source = sessionStorage.getItem(sourceKey);
  if (source === null) return;
  sessionStorage.setItem(targetKey, source);
  sessionStorage.removeItem(sourceKey);
}

export function addKSQLTab(workspace: KSQLWorkspaceState, sql: string): KSQLTab | null {
  if (workspace.tabs.length >= maxTabs) return null;
  const tab = createTab(`Query ${workspace.tabs.length + 1}`, sql);
  workspace.tabs.push(tab); workspace.activeID = tab.id; return tab;
}

export function duplicateKSQLTab(workspace: KSQLWorkspaceState, source: KSQLTab): KSQLTab | null {
  if (workspace.tabs.length >= maxTabs) return null;
  const tab = createTab(`${source.title} copy`, source.sql); workspace.tabs.push(tab); workspace.activeID = tab.id; return tab;
}

export function closeKSQLTab(workspace: KSQLWorkspaceState, id: string): void {
  const index = workspace.tabs.findIndex((tab) => tab.id === id);
  if (index < 0) return;
  workspace.tabs.splice(index, 1);
  if (!workspace.tabs.length) workspace.tabs.push(createTab("Query 1", ""));
  if (workspace.activeID === id) workspace.activeID = workspace.tabs[Math.min(index, workspace.tabs.length - 1)].id;
}

export function activeKSQLTab(workspace: KSQLWorkspaceState): KSQLTab { return workspace.tabs.find((tab) => tab.id === workspace.activeID) ?? workspace.tabs[0]; }
export function isKSQLTabDirty(tab: KSQLTab): boolean { return tab.sql !== tab.savedSQL; }
export function commitKSQLTab(tab: KSQLTab): void {
  if (tab.sql === tab.savedSQL) return;
  if (tab.savedSQL) tab.history.unshift({ savedAt: new Date().toISOString(), sql: tab.savedSQL });
  tab.history = tab.history.slice(0, 20); tab.savedSQL = tab.sql;
}

function newWorkspace(sql: string): KSQLWorkspaceState { const tab = createTab("Query 1", sql); return { tabs: [tab], activeID: tab.id, recordHistory: false }; }
function createTab(title: string, sql: string): KSQLTab { return { id: crypto.randomUUID(), title, sql, savedSQL: sql, history: [] }; }
function storageKey(clusterID: string): string { return `kafkamenu.ksql.workspace.${clusterID || "default"}`; }
function validTab(value: unknown): value is KSQLTab { const tab = value as KSQLTab; return Boolean(tab && typeof tab.id === "string" && typeof tab.title === "string" && typeof tab.sql === "string" && typeof tab.savedSQL === "string"); }
function normalizeHistory(value: unknown): KSQLRevision[] { return Array.isArray(value) ? value.slice(0, 20).filter((item) => item && typeof item.savedAt === "string" && typeof item.sql === "string").map((item) => ({ savedAt: item.savedAt, sql: item.sql.slice(0, maxDraftBytes) })) : []; }
