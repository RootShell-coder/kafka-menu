import { kafkaConnectView } from "./kafka-connect";
import { renderKafkaConnectCatalog, renderKafkaConnectCatalogDetails } from "./kafka-connect-catalog-render";
import { renderKafkaConnectors } from "./kafka-connect-connectors-render";

export function renderKafkaConnect(renderHeader: (labels: string[]) => void, appendDetail: (label: string, value: string) => void): void {
  if (kafkaConnectView() === "plugins") renderKafkaConnectCatalog(renderHeader, appendDetail);
  else renderKafkaConnectors(renderHeader, appendDetail);
}

export function renderKafkaConnectDetails(appendDetail: (label: string, value: string) => void): void {
  if (kafkaConnectView() === "plugins") renderKafkaConnectCatalogDetails(appendDetail);
}
