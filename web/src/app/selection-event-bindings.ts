import {
  type GroupSelectDetail,
  groupOffsetsNextEvent,
  groupOffsetsPreviousEvent,
  groupSelectEvent,
  type KSQLObjectSelectDetail,
  type KSQLEndpointSelectDetail,
  type KafkaConnectEndpointSelectDetail,
  kafkaConnectEndpointSelectEvent,
  ksqlEndpointSelectEvent,
  ksqlObjectSelectEvent,
  type MessageTopicSelectDetail,
  messageTopicSelectEvent,
  type SchemaSubjectSelectDetail,
  schemaSubjectSelectEvent,
  type TopicSelectDetail,
  topicSelectEvent,
} from "./events";
import { refreshKSQLObject, selectKSQLDBEndpoint } from "./ksqldb";
import { selectKafkaConnectEndpoint } from "./kafka-connect";
import { refreshGroupOffsets, refreshMessages, refreshTopicDetail } from "./resource-details";
import { refreshSchemaSubject } from "./schema-registry";
import { state } from "./state";

export function bindSelectionEvents(): void {
  window.addEventListener(topicSelectEvent, (event) => {
    const detail = (event as CustomEvent<TopicSelectDetail>).detail;
    if (detail?.name) void refreshTopicDetail(detail.name);
  });
  window.addEventListener(groupSelectEvent, (event) => {
    const detail = (event as CustomEvent<GroupSelectDetail>).detail;
    if (!detail?.groupID) return;
    state.groupOffsetsTokens = [];
    void refreshGroupOffsets(detail.groupID);
  });
  window.addEventListener(groupOffsetsNextEvent, () => {
    if (!state.selectedGroup || !state.groupOffsetsNextToken) return;
    state.groupOffsetsTokens.push(state.groupOffsetsNextToken);
    void refreshGroupOffsets(state.selectedGroup, state.groupOffsetsNextToken);
  });
  window.addEventListener(groupOffsetsPreviousEvent, () => {
    if (!state.selectedGroup || state.groupOffsetsTokens.length === 0) return;
    state.groupOffsetsTokens.pop();
    void refreshGroupOffsets(state.selectedGroup, state.groupOffsetsTokens.at(-1) ?? "");
  });
  window.addEventListener(messageTopicSelectEvent, (event) => {
    const topic = (event as CustomEvent<MessageTopicSelectDetail>).detail?.topic;
    if (topic) void refreshMessages(topic);
  });
  window.addEventListener(schemaSubjectSelectEvent, (event) => {
    const subject = (event as CustomEvent<SchemaSubjectSelectDetail>).detail?.subject;
    if (subject) void refreshSchemaSubject(subject);
  });
  window.addEventListener(ksqlObjectSelectEvent, (event) => {
    const name = (event as CustomEvent<KSQLObjectSelectDetail>).detail?.name;
    if (name) void refreshKSQLObject(name);
  });
  window.addEventListener(ksqlEndpointSelectEvent, (event) => {
    const id = (event as CustomEvent<KSQLEndpointSelectDetail>).detail?.id;
    if (id) void selectKSQLDBEndpoint(id);
  });
  window.addEventListener(kafkaConnectEndpointSelectEvent, (event) => {
    const id = (event as CustomEvent<KafkaConnectEndpointSelectDetail>).detail?.id;
    if (id) void selectKafkaConnectEndpoint(id);
  });
}
