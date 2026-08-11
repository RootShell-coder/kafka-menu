const threshold = 100;
const estimatedRowHeight = 36;
const overscan = 12;

let enabled = false;
let frame = 0;
let restoreFrame = 0;
let boundContainer: HTMLElement | null = null;
let rerender: (() => void) | null = null;
let scrollRatio = 0;

export interface MessageVirtualWindow<T> {
  rows: T[];
  start: number;
  top: number;
  bottom: number;
  virtualized: boolean;
}

export function virtualMessageRows<T>(rows: T[], render: () => void): MessageVirtualWindow<T> {
  bindVirtualScroll(render);
  enabled = rows.length > threshold;
  if (!enabled || !boundContainer) return { rows, start: 0, top: 0, bottom: 0, virtualized: false };
  const visible = Math.max(1, Math.ceil(boundContainer.clientHeight / estimatedRowHeight));
  const windowSize = visible + overscan * 2;
  const maxStart = Math.max(0, rows.length - windowSize);
  const requestedStart = Math.round(scrollRatio * maxStart);
  const start = Math.min(Math.max(0, requestedStart), maxStart);
  if (restoreFrame) cancelAnimationFrame(restoreFrame);
  const expectedRatio = scrollRatio;
  restoreFrame = requestAnimationFrame(() => {
    restoreFrame = 0;
    if (!boundContainer) return;
    const maxScroll = Math.max(0, boundContainer.scrollHeight - boundContainer.clientHeight);
    boundContainer.scrollTop = expectedRatio * maxScroll;
  });
  const end = Math.min(rows.length, start + windowSize);
  return {
    rows: rows.slice(start, end), start,
    top: start * estimatedRowHeight,
    bottom: end < rows.length ? (rows.length - end) * estimatedRowHeight : estimatedRowHeight,
    virtualized: true,
  };
}

export function appendMessageVirtualSpacer(body: HTMLElement, height: number): void {
  if (height <= 0) return;
  const row = document.createElement("tr"); row.className = "message-virtual-spacer"; row.setAttribute("aria-hidden", "true");
  const cell = document.createElement("td"); cell.colSpan = 7; cell.style.height = "auto"; cell.style.padding = "0"; cell.style.border = "0";
  const space = document.createElement("div"); space.style.height = `${height}px`; space.style.pointerEvents = "none";
  cell.append(space); row.append(cell); body.append(row);
}

function bindVirtualScroll(render: () => void): void {
  rerender = render;
  const container = document.querySelector<HTMLElement>(".main-panel .table-wrap");
  if (!container || container === boundContainer) return;
  boundContainer = container;
  container.addEventListener("scroll", () => {
    const maxScroll = Math.max(0, container.scrollHeight - container.clientHeight);
    const nextRatio = maxScroll > 0 ? container.scrollTop / maxScroll : 0;
    if (restoreFrame && scrollRatio > 0 && nextRatio === 0) return;
    if (Math.abs(nextRatio - scrollRatio) < 0.001) return;
    scrollRatio = nextRatio;
    if (!enabled || frame) return;
    frame = requestAnimationFrame(() => { frame = 0; rerender?.(); });
  }, { passive: true });
}
