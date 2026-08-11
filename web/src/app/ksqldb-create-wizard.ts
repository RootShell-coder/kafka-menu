interface CreateSpec {
  kind: "STREAM" | "TABLE";
  name: string;
  topic: string;
  columns: string;
  valueFormat: string;
  keyFormat: string;
  partitions: string;
  replicas: string;
  timestamp: string;
  timestampFormat: string;
}

export function openKSQLCreateWizard(applySQL: (sql: string) => void): void {
  document.querySelector<HTMLDialogElement>(".ksql-create-wizard-dialog")?.remove();
  const dialog = document.createElement("dialog");
  dialog.className = "editor-dialog ksql-create-wizard-dialog";
  dialog.innerHTML = `<form method="dialog" class="editor-form ksql-create-wizard-form">
    <header><div><h2>Create stream or table</h2><p>Build a common ksqlDB CREATE statement without JSON configuration.</p></div></header>
    <div class="ksql-create-grid">
      <label>Object type<select name="kind"><option>STREAM</option><option>TABLE</option></select></label>
      <label>Name<input name="name" autocomplete="off" placeholder="ORDERS"></label>
      <label class="wide">Kafka topic<input name="topic" autocomplete="off" placeholder="orders.created"></label>
      <label class="wide">Columns <span>(one NAME TYPE per line)</span><textarea name="columns" rows="5" spellcheck="false" placeholder="ID VARCHAR\nTOTAL DECIMAL(12,2)"></textarea></label>
      <label>Value format<select name="value-format"><option>JSON</option><option>AVRO</option><option>PROTOBUF</option><option>DELIMITED</option><option>KAFKA</option></select></label>
      <label>Key format<select name="key-format"><option value="">Not specified</option><option>KAFKA</option><option>JSON</option><option>AVRO</option><option>PROTOBUF</option></select></label>
      <label>Partitions<input name="partitions" type="number" min="1" placeholder="Broker default"></label>
      <label>Replicas<input name="replicas" type="number" min="1" placeholder="Broker default"></label>
      <label>Timestamp column<input name="timestamp" autocomplete="off" placeholder="Not specified"></label>
      <label>Timestamp format<input name="timestamp-format" autocomplete="off" placeholder="yyyy-MM-dd HH:mm:ss"></label>
    </div>
    <section class="ksql-create-preview"><strong>SQL preview</strong><pre data-sql-preview></pre><p data-validation role="alert"></p></section>
    <footer class="dialog-actions"><button type="button" data-cancel>Cancel</button><button type="button" class="primary" data-apply disabled>Use in editor</button></footer>
  </form>`;
  document.body.append(dialog);
  const form = dialog.querySelector<HTMLFormElement>("form")!;
  const preview = dialog.querySelector<HTMLElement>("[data-sql-preview]")!;
  const validation = dialog.querySelector<HTMLElement>("[data-validation]")!;
  const apply = dialog.querySelector<HTMLButtonElement>("[data-apply]")!;
  const update = () => {
    try {
      const sql = createSQL(readSpec(form));
      preview.textContent = sql;
      validation.textContent = "";
      apply.disabled = false;
    } catch (error) {
      preview.textContent = "Complete the required fields to generate SQL.";
      validation.textContent = error instanceof Error ? error.message : String(error);
      apply.disabled = true;
    }
  };
  form.addEventListener("input", update);
  form.addEventListener("change", update);
  dialog.querySelector<HTMLButtonElement>("[data-cancel]")!.onclick = () => dialog.close();
  apply.onclick = () => { applySQL(createSQL(readSpec(form))); dialog.close(); };
  dialog.addEventListener("close", () => dialog.remove(), { once: true });
  update();
  dialog.showModal();
  dialog.querySelector<HTMLInputElement>('input[name="name"]')!.focus();
}

function readSpec(form: HTMLFormElement): CreateSpec {
  const value = (name: string) => (form.elements.namedItem(name) as HTMLInputElement | HTMLSelectElement | HTMLTextAreaElement).value.trim();
  return {
    kind: value("kind") as CreateSpec["kind"], name: value("name"), topic: value("topic"), columns: value("columns"),
    valueFormat: value("value-format"), keyFormat: value("key-format"), partitions: value("partitions"), replicas: value("replicas"),
    timestamp: value("timestamp"), timestampFormat: value("timestamp-format"),
  };
}

function createSQL(spec: CreateSpec): string {
  requireIdentifier(spec.name, "Object name");
  if (!spec.topic) throw new Error("Kafka topic is required");
  const columns = parseColumns(spec.columns);
  if (!columns.length) throw new Error("At least one column is required");
  if (spec.timestamp) requireIdentifier(spec.timestamp, "Timestamp column");
  if (spec.timestampFormat && !spec.timestamp) throw new Error("Timestamp format requires a timestamp column");
  const properties = [`KAFKA_TOPIC='${sqlString(spec.topic)}'`, `VALUE_FORMAT='${spec.valueFormat}'`];
  if (spec.keyFormat) properties.push(`KEY_FORMAT='${spec.keyFormat}'`);
  if (spec.partitions) properties.push(`PARTITIONS=${positiveInteger(spec.partitions, "Partitions")}`);
  if (spec.replicas) properties.push(`REPLICAS=${positiveInteger(spec.replicas, "Replicas")}`);
  if (spec.timestamp) properties.push(`TIMESTAMP='${spec.timestamp}'`);
  if (spec.timestampFormat) properties.push(`TIMESTAMP_FORMAT='${sqlString(spec.timestampFormat)}'`);
  return `CREATE ${spec.kind} ${spec.name} (\n${columns.map((column) => `  ${column}`).join(",\n")}\n) WITH (\n${properties.map((property) => `  ${property}`).join(",\n")}\n);`;
}

function parseColumns(value: string): string[] {
  return value.split(/\r?\n/).map((line) => line.trim()).filter(Boolean).map((line) => {
    const match = /^([A-Za-z_][A-Za-z0-9_]*)\s+(.+)$/.exec(line);
    if (!match || /[;\r\n]/.test(match[2])) throw new Error(`Invalid column definition: ${line}`);
    return `${match[1]} ${match[2]}`;
  });
}

function requireIdentifier(value: string, label: string): void {
  if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(value)) throw new Error(`${label} must be an unquoted ksqlDB identifier`);
}

function positiveInteger(value: string, label: string): number {
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < 1) throw new Error(`${label} must be a positive integer`);
  return parsed;
}

function sqlString(value: string): string { return value.replaceAll("'", "''"); }
