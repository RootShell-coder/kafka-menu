import { openRootSmokePage } from "./focused-smoke-shell.mjs";

const { browser, page, openScreen } = await openRootSmokePage();
try {
  await openScreen("Overview");
  await page.locator("#metrics .metric").first().waitFor({ state: "visible", timeout: 30000 });
  const wide = await layoutAt(page, 1800, 1, 6);
  const medium = await layoutAt(page, 1200, 2, 3);
  const narrow = await layoutAt(page, 800, 3, 2);
  const mobile = await layoutAt(page, 390, 6, 1);
  console.log(JSON.stringify({ cards: 6, wide, medium, narrow, mobile }));
} finally {
  await browser.close();
}

async function layoutAt(page, width, expectedRows, expectedColumns) {
  await page.setViewportSize({ width, height: 900 });
  await page.waitForTimeout(100);
  const boxes = await page.locator("#metrics .metric").evaluateAll((nodes) => nodes.map((node) => {
    const box = node.getBoundingClientRect();
    return { x: Math.round(box.x), y: Math.round(box.y), width: Math.round(box.width) };
  }));
  if (boxes.length !== 6) throw new Error(`Overview has ${boxes.length} metric cards at ${width}px, want 6`);
  const rows = grouped(boxes.map((box) => box.y));
  const columns = Math.max(...rows.map((y) => boxes.filter((box) => Math.abs(box.y - y) <= 2).length));
  if (rows.length !== expectedRows || columns !== expectedColumns || boxes.some((box) => box.width <= 0)) {
    throw new Error(`Unexpected overview layout at ${width}px: rows=${rows.length}, columns=${columns}, boxes=${JSON.stringify(boxes)}`);
  }
  return { width, rows: rows.length, columns };
}

function grouped(values) {
  const groups = [];
  for (const value of values.sort((a, b) => a - b)) {
    if (!groups.some((item) => Math.abs(item - value) <= 2)) groups.push(value);
  }
  return groups;
}
