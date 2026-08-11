export interface PrincipalChoice { key: string; label: string; search: string; }

export function createPrincipalCombobox(choices: PrincipalChoice[], placeholder: string): { input: HTMLInputElement; list: HTMLDataListElement; value: () => string } {
  const input = document.createElement("input");
  input.type = "search";
  input.className = "details-select principal-combobox";
  input.placeholder = placeholder;
  input.autocomplete = "off";
  input.setAttribute("role", "combobox");
  const list = document.createElement("datalist");
  list.id = `principal-options-${globalThis.crypto?.randomUUID?.() ?? Math.random().toString(16).slice(2)}`;
  input.setAttribute("list", list.id);
  const keys = new Map<string, string>();
  for (const choice of choices) {
    const option = document.createElement("option");
    option.value = choice.label;
    option.label = choice.search === choice.label ? "" : choice.search;
    list.append(option);
    keys.set(choice.label.toLocaleLowerCase(), choice.key);
  }
  return { input, list, value: () => keys.get(input.value.trim().toLocaleLowerCase()) ?? "" };
}
