export function downloadJSON(filename: string, value: unknown): void {
  const blob = new Blob([`${JSON.stringify(value, null, 2)}\n`], { type: "application/json" });
  const url = URL.createObjectURL(blob);
  const link = document.createElement("a");
  link.href = url;
  link.download = filename;
  link.click();
  URL.revokeObjectURL(url);
}

export function chooseJSONFile(handler: (file: File) => Promise<void>): void {
  const input = document.createElement("input");
  input.type = "file";
  input.accept = "application/json,.json";
  input.addEventListener("change", () => {
    const file = input.files?.[0];
    if (file) void handler(file);
  });
  input.click();
}

export function transferFilename(resource: string): string {
  return `kafkamenu-${resource}-${new Date().toISOString().slice(0, 10)}.json`;
}
