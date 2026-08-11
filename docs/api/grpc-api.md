# gRPC API

## Current Transport Status

`proto/kafkamenu/v1/kafkamenu.proto` defines the target typed API and
`internal/grpcapi` implements presentation-independent service logic and tests.
The current executable does **not** start a network gRPC server and does not
register generated protobuf handlers. Browser production traffic currently
uses HTTP/JSON plus SSE from `internal/httpapi`.

Until a gRPC listener is wired, the `.proto` file is a versioned design
contract, not a reachable endpoint. Do not publish a Traefik gRPC route or
claim gRPC-Web support before generated bindings, interceptors, health service
and integration tests exist.

## Package And Versioning

- Protobuf package: `kafkamenu.v1`
- Go package: `github.com/RootShell-coder/kafka-menu/proto/kafkamenu/v1;kafkamenuv1`
- Compatibility policy: add fields with new numbers; never reuse or reinterpret
  an existing field number; reserve removed numbers and names.
- Times are currently RFC3339 strings in the draft. A future cleanup may use
  `google.protobuf.Timestamp`, but that is a breaking API-shape decision and
  must be made before public gRPC release.

## Services

| Service                   | RPCs                                                                                 | Responsibility                               |
| ------------------------- | ------------------------------------------------------------------------------------ | -------------------------------------------- |
| `ClusterService`          | `ListClusters`, `GetCluster`, `TestCluster`, `SelectCluster`                         | Cluster discovery and per-session selection. |
| `MetadataService`         | Overview, topics, broker storage/configs, groups, feature snapshots, `WatchMetadata` | Read-only Kafka metadata.                    |
| `AuditService`            | `ListAuditEvents`                                                                    | Bounded operator audit history.              |
| `BrokerService`           | Preview/apply broker configs                                                         | Validate-only and durable config mutation.   |
| `MessageService`          | Produce one/batch, preview/apply delete-records                                      | Bounded payload operations.                  |
| `TopicService`            | Create/delete/config/partition operations                                            | Topic lifecycle.                             |
| `ACLService`              | List/create/delete preview/apply                                                     | ACL administration.                          |
| `QuotaService`            | List and preview/apply                                                               | Client quota administration.                 |
| `SCRAMService`            | Metadata list and write-only upsert/delete                                           | SCRAM credential lifecycle.                  |
| `ReassignmentService`     | Reassignments, operations, leadership and `WatchOperations`                          | Long-running cluster operations.             |
| `ClusterFeatureService`   | Preview/apply finalized feature updates                                              | High-risk feature-level changes.             |
| `ConsumerGroupService`    | Offset reset/delete, group delete, static-member removal                             | Consumer-group mutations.                    |
| `KerberosMaterialService` | Metadata list, add/replace/delete                                                    | Write-only managed Kerberos files.           |

## Common Request Model

Cluster contracts carry a required explicit `kafka_version` and
`ListClustersResponse.supported_kafka_versions`. Stored clusters without a
valid explicit version can still be listed for repair, but typed test, select
and operator service resolution rejects them before opening a Sarama client.
Broker `ApiVersions` verifies capabilities and does not replace the configured
product version.

`ClusterRef` identifies an explicit cluster. When omitted by an eventual browser
bridge, the bridge may resolve the authenticated session selection; direct
machine clients should send an ID. Server authorization must still verify that
the principal is assigned to that cluster.

`PageRequest` carries:

- `page_size`, bounded by the service;
- opaque `page_token`;
- `filter`;
- `sort` and `descending`;
- optional `field_mask`.

Clients must treat page tokens as opaque and restart pagination after changing
filter, sort, field mask or active cluster.

## Mutation Contract

Every mutation RPC follows the same rules:

1. Authentication and local group resolution happen in interceptors.
2. Service authorization checks capability, topic/group scope and readonly
   cluster policy.
3. Feature-gated calls require the Kafka API on every broker and any runtime
   probe required by Core.
4. Preview RPCs call validate-only APIs where Kafka provides them and otherwise
   return a signed, expiring snapshot.
5. Apply RPCs require `idempotency_key` and exact confirmation for destructive
   operations.
6. Responses use `DurableOperation` and typed `OperationResult`; password,
   message and private-key bytes are never returned or persisted.

## Error Model

Core uses stable error codes including:

- `invalid_request`, `invalid_update_version`;
- `authentication_failed`, `authorization_failed`;
- `unsupported_by_cluster`;
- `not_found`, `conflict`, `throttled`;
- `broker_unavailable`, `timeout`, `partial_success`, `internal`.

The network server should map these to canonical gRPC status codes and attach a
typed detail message rather than exposing raw Sarama errors. Recommended mapping:

| Core code                  | gRPC status                                 |
| -------------------------- | ------------------------------------------- |
| invalid request/update     | `INVALID_ARGUMENT` or `FAILED_PRECONDITION` |
| authentication             | `UNAUTHENTICATED`                           |
| authorization/readonly     | `PERMISSION_DENIED`                         |
| unsupported feature        | `UNIMPLEMENTED` or `FAILED_PRECONDITION`    |
| not found                  | `NOT_FOUND`                                 |
| idempotency conflict       | `ALREADY_EXISTS`                            |
| throttled/queue full       | `RESOURCE_EXHAUSTED`                        |
| timeout                    | `DEADLINE_EXCEEDED`                         |
| unavailable broker/storage | `UNAVAILABLE`                               |

## Streaming

`WatchMetadata` and `WatchOperations` are server streams. Streams are scoped to
principal, authenticated session and selected cluster. Selection changes,
logout, assignment removal and cluster disable/delete must cancel the old
stream. Emit snapshots/deltas only after state changes plus bounded keepalive;
never run an unbounded Kafka call in the stream writer.

## Authentication And Traefik Plan

The preferred machine transport is gRPC over TLS. Internal cleartext may use
h2c only inside a trusted network. Browser choices are:

1. gRPC-Web through Traefik when its route/middleware combination is verified;
2. Connect-compatible generated clients;
3. the existing thin HTTP/JSON bridge.

Before activation, implement:

- generated Go protobuf/grpc bindings;
- a separate or shared HTTP/2 listener;
- authentication, request-id, timeout, capability and audit interceptors;
- standard gRPC health/reflection policy;
- message size limits and stream quotas;
- Traefik h2c/TLS manifests and end-to-end tests;
- browser gRPC-Web compatibility tests.

## HTTP Bridge Mapping

The HTTP API uses the same Core concepts but is not generated from protobuf.
Important mappings are:

| gRPC                                  | HTTP                                 |
| ------------------------------------- | ------------------------------------ |
| `MetadataService.GetOverview`         | `GET /api/v1/overview`               |
| `MetadataService.ListTopics`          | `GET /api/v1/topics`                 |
| `MetadataService.WatchMetadata`       | `GET /api/v1/watch/metadata` (SSE)   |
| `ClusterService.ListClusters`         | `GET /api/v1/clusters`               |
| `ClusterService.SelectCluster`        | `POST /api/v1/clusters/{id}/select`  |
| `MessageService.ProduceMessage`       | `POST /api/v1/messages`              |
| `ACLService.ListACLs`                 | `GET /api/v1/acls`                   |
| `QuotaService.ListClientQuotas`       | `GET /api/v1/quotas`                 |
| `SCRAMService.ListSCRAMCredentials`   | `GET /api/v1/scram`                  |
| `ReassignmentService.ListOperations`  | `GET /api/v1/operations`             |
| `ReassignmentService.WatchOperations` | `GET /api/v1/watch/operations` (SSE) |

The complete reachable HTTP contract is in [openapi.yaml](../openapi.yaml).
