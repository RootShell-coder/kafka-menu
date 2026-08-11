const maxRenderedSchemaBytes = 1024 * 1024;
const maxDiffLines = 400;

export function canonicalSchema(source: string): string {
  try {
    return bounded(JSON.stringify(sortJSON(JSON.parse(source)), null, 2));
  } catch {
    return bounded(source.trim());
  }
}

export function rawSchema(source: string): string { return bounded(source); }

export function unifiedSchemaDiff(previous: string, current: string): string {
  const left = canonicalSchema(previous).split("\n");
  const right = canonicalSchema(current).split("\n");
  const body = left.length <= maxDiffLines && right.length <= maxDiffLines ? lcsDiff(left, right) : coarseDiff(left, right);
  return ["--- comparison", "+++ selected", ...body].join("\n");
}

function lcsDiff(left: string[], right: string[]): string[] {
  const table = Array.from({ length: left.length + 1 }, () => new Uint16Array(right.length + 1));
  for (let i = left.length - 1; i >= 0; i -= 1) for (let j = right.length - 1; j >= 0; j -= 1) {
    table[i][j] = left[i] === right[j] ? table[i + 1][j + 1] + 1 : Math.max(table[i + 1][j], table[i][j + 1]);
  }
  const output: string[] = [];
  let i = 0; let j = 0;
  while (i < left.length || j < right.length) {
    if (i < left.length && j < right.length && left[i] === right[j]) { output.push(` ${left[i]}`); i += 1; j += 1; }
    else if (j < right.length && (i === left.length || table[i][j + 1] >= table[i + 1][j])) { output.push(`+${right[j]}`); j += 1; }
    else { output.push(`-${left[i]}`); i += 1; }
  }
  return output;
}

function coarseDiff(left: string[], right: string[]): string[] {
  let prefix = 0;
  while (prefix < left.length && prefix < right.length && left[prefix] === right[prefix]) prefix += 1;
  let suffix = 0;
  while (suffix < left.length - prefix && suffix < right.length - prefix && left[left.length - 1 - suffix] === right[right.length - 1 - suffix]) suffix += 1;
  return [
    ...left.slice(0, prefix).map((line) => ` ${line}`),
    ...left.slice(prefix, left.length - suffix).map((line) => `-${line}`),
    ...right.slice(prefix, right.length - suffix).map((line) => `+${line}`),
    ...left.slice(left.length - suffix).map((line) => ` ${line}`),
  ];
}

function sortJSON(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(sortJSON);
  if (!value || typeof value !== "object") return value;
  return Object.fromEntries(Object.entries(value as Record<string, unknown>).sort(([left], [right]) => left.localeCompare(right)).map(([key, item]) => [key, sortJSON(item)]));
}

function bounded(value: string): string {
  return value.length <= maxRenderedSchemaBytes ? value : `${value.slice(0, maxRenderedSchemaBytes)}\n… schema view truncated at 1 MiB`;
}
