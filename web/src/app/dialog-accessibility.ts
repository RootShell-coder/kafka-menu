let generatedHeadingID = 0;

export function bindDialogAccessibility(): void {
  labelDialogs(document);
  new MutationObserver((records) => {
    for (const record of records) {
      for (const node of record.addedNodes) if (node instanceof Element) labelDialogs(node);
    }
  }).observe(document.body, { childList: true, subtree: true });
}

function labelDialogs(root: ParentNode): void {
  const dialogs = root instanceof HTMLDialogElement ? [root] : [...root.querySelectorAll<HTMLDialogElement>("dialog")];
  for (const dialog of dialogs) {
    if (dialog.hasAttribute("aria-label") || dialog.hasAttribute("aria-labelledby")) continue;
    const heading = dialog.querySelector<HTMLElement>("h1, h2, h3");
    if (!heading) continue;
    if (!heading.id) heading.id = `dialog-heading-${++generatedHeadingID}`;
    dialog.setAttribute("aria-labelledby", heading.id);
  }
}
