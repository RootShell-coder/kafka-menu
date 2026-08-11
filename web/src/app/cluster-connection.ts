import type { ResourceState } from "./state";

export interface ClusterConnectionStatus {
  state: ResourceState;
  error: string;
}

export function connectionMessage(error: string): string {
  const normalized = error.toLowerCase();
  if (normalized.includes("available brokers") || normalized.includes("connection refused") || normalized.includes("eof")) {
    return "Unable to connect to the Kafka cluster. Check broker addresses, TLS/SASL settings, and certificates.";
  }
  if (normalized.includes("certificate") || normalized.includes("x509") || normalized.includes("tls")) {
    return "Kafka rejected the TLS connection. Check the selected CA, client certificate, private key, and server name.";
  }
  if (normalized.includes("authentication") || normalized.includes("sasl")) {
    return "Kafka authentication failed. Check the SASL mechanism and credentials.";
  }
  return "Unable to connect to the Kafka cluster. Check the connection settings.";
}

export function technicalConnectionError(error: string): string {
  const lines = error
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter(Boolean);
  return [...new Set(lines)].join(": ") || "No technical details were returned";
}
