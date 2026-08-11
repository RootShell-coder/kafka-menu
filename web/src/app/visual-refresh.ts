let silentDepth = 0;

export function visualRefreshSuppressed(): boolean { return silentDepth > 0; }

export async function withoutVisualRefresh<T>(action: () => Promise<T>): Promise<T> {
  silentDepth++;
  try { return await action(); }
  finally { silentDepth--; }
}
