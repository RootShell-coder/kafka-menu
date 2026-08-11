const htmlReplacements: Record<string, string> = {
  "&": "&amp;",
  "<": "&lt;",
  ">": "&gt;",
  '"': "&quot;",
  "'": "&#39;",
};

export function escapeHTML(value: unknown): string {
  return String(value).replace(/[&<>"']/g, (char) => htmlReplacements[char] ?? char);
}

export function escapeAttribute(value: unknown): string {
  return escapeHTML(value).replace(/`/g, "&#96;");
}

export function formatRowCount(count: number): string {
	return `${count} ${count === 1 ? "row" : "rows"}`;
}

export function statusBadge(label: string, variant: "success" | "warning" | "danger" | "neutral" = "neutral"): string {
	return `<span class="status-badge ${variant}">${escapeHTML(label)}</span>`;
}

export function bindSelectableRow(row: HTMLTableRowElement, selected: boolean, select: () => void): void {
  row.tabIndex = 0;
  row.setAttribute("aria-selected", String(selected));
  row.addEventListener("click", select);
  row.addEventListener("keydown", (event) => {
		if (event.key === "Enter" || event.key === " ") {
			event.preventDefault();
			select();
			return;
		}
		if (event.key !== "ArrowDown" && event.key !== "ArrowUp") return;
		const rows = [...(row.parentElement?.querySelectorAll<HTMLTableRowElement>("tr[tabindex='0']") ?? [])];
		const current = rows.indexOf(row);
		const next = event.key === "ArrowDown" ? rows[current + 1] : rows[current - 1];
		if (!next) return;
		event.preventDefault();
		next.focus();
		next.click();
  });
}

export function setFormSubmitting(form: HTMLFormElement, submitting: boolean): void {
  form.setAttribute("aria-busy", String(submitting));
  const submit = form.querySelector("button[type='submit']");
  if (submit instanceof HTMLButtonElement) {
    submit.disabled = submitting;
  }
}
