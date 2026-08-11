const saslAliases: Record<string, string> = {
  PLAIN: "PLAIN",
  "SASL/PLAIN": "PLAIN",
  "SCRAM-SHA-256": "SCRAM-SHA-256",
  SCRAMSHA256: "SCRAM-SHA-256",
  "SCRAM-SHA-512": "SCRAM-SHA-512",
  SCRAMSHA512: "SCRAM-SHA-512",
  OAUTH: "OAUTHBEARER",
  "OAUTH-BEARER": "OAUTHBEARER",
  OAUTHBEARER: "OAUTHBEARER",
  GSSAPI: "GSSAPI",
  KERBEROS: "GSSAPI",
};

export function normalizeSASLMechanism(value: string | undefined): string | null {
  const normalized = (value ?? "").trim().toUpperCase().replaceAll("_", "-");
  if (!normalized || normalized === "NONE") {
    return "";
  }
  return saslAliases[normalized] ?? null;
}
