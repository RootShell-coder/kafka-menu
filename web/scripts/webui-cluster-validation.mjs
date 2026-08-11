export function validateClusterUI({ screens, dialogs, offlineCheck }) {
  const issues = [];
  const clusterScreen = screens.find((screen) => screen.navigation === "Clusters");
  for (const expected of ["Create cluster", "Import", "Export", "Edit", "Platform endpoints", "Delete"]) {
    if (!clusterScreen?.screenActions.includes(expected)) issues.push(`Clusters: missing ${expected} screen action`);
  }
  if (!clusterScreen?.headers.includes("Connection")) issues.push("Clusters: missing Connection status column");
  if (!clusterScreen?.headers.includes("Kafka version")) issues.push("Clusters: missing Kafka version column");
  if (!clusterScreen?.headers.includes("Compatibility")) issues.push("Clusters: missing Kafka compatibility column");
  if ((clusterScreen?.principalSearchCount ?? 0) < 1) issues.push("Clusters: searchable user assignment control is missing");
  if (clusterScreen?.headers.includes("Bootstrap")) issues.push("Clusters: Bootstrap should be shown in details, not the table");
  if (offlineCheck && !offlineCheck.hasOperatorMessage) issues.push("Clusters: Offline details are missing the operator message");
  if (offlineCheck && offlineCheck.eofCount > 1) issues.push(`Clusters: Offline details repeat EOF ${offlineCheck.eofCount} times`);

  const createDialog = dialogs.find((dialog) => dialog.screen === "Clusters" && dialog.action === "Create cluster");
  const secretLabels = [
    "Username", "Password", "Token endpoint", "Client ID", "Client secret", "OAuth scopes", "OAuth extensions JSON",
    "Service", "Realm", "Kerberos config", "Authentication", "Kerberos username", "Kerberos password", "Keytab", "Credential cache",
  ];
  for (const label of secretLabels) {
    if (!createDialog?.labels.includes(label)) issues.push(`Clusters Create: missing write-only ${label} field`);
  }
  if (!createDialog?.saslOptions?.some((option) => option.includes("GSSAPI"))) issues.push("Clusters Create: GSSAPI option is missing");
  if (createDialog?.saslDisabledOptions?.some((option) => option.includes("GSSAPI"))) issues.push("Clusters Create: managed GSSAPI remains disabled");
  if (createDialog?.kerberosPathFields !== 0) issues.push("Clusters Create: GSSAPI exposes a server path field");
  if ((createDialog?.kerberosAuthOptions?.length ?? 0) !== 3) issues.push("Clusters Create: expected user/password, keytab and ccache auth modes");
  if (createDialog?.kafkaVersionControl?.tag !== "SELECT" || !createDialog?.kafkaVersionControl?.required) issues.push("Clusters Create: Kafka version must be a required select");
  const kafkaVersionOptions = createDialog?.kafkaVersionOptions ?? [];
  if (!kafkaVersionOptions.some((option) => option.value && !option.disabled)) issues.push("Clusters Create: supported Kafka version options are missing");
  if (kafkaVersionOptions.some((option) => ["auto", "default"].includes(option.value.toLowerCase()))) issues.push("Clusters Create: automatic/default Kafka version remains selectable");
  if (kafkaVersionOptions.some((option) => option.value === "" && !option.disabled)) issues.push("Clusters Create: empty Kafka version remains selectable");
  return issues;
}

