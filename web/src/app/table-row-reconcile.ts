export function reconcileTableRows<T>(
  body: HTMLTableSectionElement,
  items: T[],
  keyOf: (item: T) => string,
  create: () => HTMLTableRowElement,
  update: (row: HTMLTableRowElement, item: T) => void,
): void {
  const existing = new Map<string, HTMLTableRowElement>();
  for (const row of body.rows) {
    if (row.dataset.rowKey) existing.set(row.dataset.rowKey, row);
  }
  const retained = new Set<HTMLTableRowElement>();
  let cursor: Element | null = body.firstElementChild;
  for (const item of items) {
    const key = keyOf(item);
    const row = existing.get(key) ?? create();
    row.dataset.rowKey = key;
    update(row, item);
    retained.add(row);
    if (row !== cursor) body.insertBefore(row, cursor);
    cursor = row.nextElementSibling;
  }
  for (const row of [...body.rows]) {
    if (!retained.has(row)) row.remove();
  }
}

export function setCellText(cell: HTMLTableCellElement, value: string): void {
  if (cell.textContent !== value) cell.textContent = value;
}
