# Kafka Platform Coverage

This document describes the current Kafka Platform API coverage for Kafka Menu.
Use the [Apache Kafka documentation references](kafka-documentation.md) for
version-specific upstream behavior.

Scope:

- Sarama/Kafka protocol operations;
- Schema Registry REST API;
- ksqlDB/kSQL REST API.

Rule: do not expose raw low-level APIs directly. Every feature must become a
clear operator workflow with limits, capability checks, readonly checks where
applicable, audit events for writes, and tests.

## Status Legend

- `done`: implemented and tested;
- `partial`: implemented with known gaps;
- `planned`: planned but not implemented;
- `deferred`: intentionally postponed;
- `blocked`: blocked by missing dependency or design decision.

## Sarama / Kafka Core

The in-process connection configuration matrix covers PLAINTEXT, TLS, mTLS,
PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, refreshable OAUTHBEARER and all three
Sarama GSSAPI auth modes. A disposable Kafka 4.0.0 core profile now proves real
broker connections for PLAINTEXT, TLS, mTLS, PLAIN, both SCRAM mechanisms and
listener-scoped OAUTHBEARER backed by Keycloak 26.3.2. It also verifies JWT/JWKS
validation and invalid OAuth client-secret redaction. A separate disposable MIT
Kerberos profile proves GSSAPI password, keytab and ccache authentication plus
invalid password and malformed-material rejection against Kafka 4.0.0.

Managed GSSAPI groundwork no longer accepts persisted filesystem paths.
PostgreSQL and Core retain only logical config/keytab/ccache references;
`KerberosVolume` resolves them inside the server-owned mounted volume when
Sarama builds a client. PostgreSQL metadata, atomic replacement preflight/
rollback, in-use deletion guard and protected write-only HTTP lifecycle are
implemented. Typed gRPC contracts/service enforce the same authorization and
write-only response boundary. The Connection Materials WebUI provides separate
TLS/Kerberos metadata modes and add/replace/delete file workflows without read,
download or path controls. Cluster Create/Edit supports managed config/keytab/
ccache selectors, service, realm and all three auth modes; its protected Edit
endpoint exposes only non-secret settings and logical references. The real
Kerberos broker profile is verified; rebuilt application-container persistence
remains open. Managed TLS/mTLS add, successful replacement, failed-preflight
rollback, referenced-delete guard and final deletion passed against the real
Kafka 4.0.0 disposable mTLS listener on 2026-07-15.

Durable mutations preserve typed `partial` and `outcome_unknown` states even
when Core also returns an aggregate error. PostgreSQL result JSON and the
Operations UI retain sanitized per-target statuses and error codes; partial and
unknown outcomes are warnings, while only definitive failure is rendered as a
danger state. Broker-side timeout/partial fault injection remains part of the
destructive integration matrix.

Once a durable record exists, both HTTP and gRPC return its operation ID,
status, sanitized target/result and error text as an application result,
including immediate failed/partial/unknown outcomes. gRPC errors are reserved
for failures before record creation and conflicting idempotency-key reuse, so a
client never loses the handle required to follow reconciliation.

Mutation previews that produce a plan rather than an `OperationResult` use the
same normalized HTTP errors as apply paths. In particular, compatibility
ceilings are returned as `409 unsupported_by_cluster`, throttling as `429`, and
timeouts as `504`; unknown adapter errors are replaced by a sanitized fallback.

| Area             | Feature                                                                                | Service method                                                                               | UI surface                                              | Audit                                                           | Tests                                  | Status                                                                                                                                                                                                                                                                                                                                                                                                                            |
| ---------------- | -------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------- | ------------------------------------------------------- | --------------------------------------------------------------- | -------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Metadata         | Broker/controller overview, per-node protocol status and replica lag/storage summary   | `ListBrokers`, broker `ApiVersions`, `DescribeLogDirs`, `TestConnection`                     | Overview, Brokers                                       | no                                                              | Core/HTTP/WebUI/unit/build             | done; absent metadata nodes require an external expected-node inventory                                                                                                                                                                                                                                                                                                                                                           |
| Metadata         | Broker configs                                                                         | `ListBrokerConfigs`                                                                          | Broker Configs                                          | no                                                              | unit/API/browser smoke                 | done                                                                                                                                                                                                                                                                                                                                                                                                                              |
| Brokers          | Durable incremental broker config set/delete with validate-only preview                | `AlterBrokerConfigs`                                                                         | Broker Configs action, Operations                       | sanitized intent/result; values excluded                        | Core/gRPC/HTTP/Docker                  | done; 2026-07-15 destructive set/read/delete/inherited-restore fixture passed                                                                                                                                                                                                                                                                                                                                                     |
| Metadata         | Topic list                                                                             | `ListTopics`                                                                                 | Topics                                                  | no                                                              | unit/integration/manual                | done                                                                                                                                                                                                                                                                                                                                                                                                                              |
| Metadata         | Topic details, partitions, ISR, offsets and configs                                    | `DescribeTopics`                                                                             | Topic Details                                           | no                                                              | unit/manual                            | partial                                                                                                                                                                                                                                                                                                                                                                                                                           |
| Topics           | Create topic                                                                           | `CreateTopic`                                                                                | Topics action, Operations                               | `topic.create`, `topic.create_validate`; values excluded        | Core/gRPC/HTTP/Docker                  | done; 2026-07-15 destructive lifecycle passed                                                                                                                                                                                                                                                                                                                                                                                     |
| Topics           | Delete topic                                                                           | `DeleteTopic`                                                                                | Topics action, Operations                               | `topic.delete`                                                  | Core/gRPC/HTTP/Docker                  | done; 2026-07-15 destructive cleanup passed                                                                                                                                                                                                                                                                                                                                                                                       |
| Topics           | Alter topic configs                                                                    | `AlterTopicConfigs`                                                                          | Topics action, Operations                               | `topic.config_update`, `topic.config_validate`; values excluded | Core/gRPC/HTTP/Docker                  | done; 2026-07-15 set/read/reset fixture passed                                                                                                                                                                                                                                                                                                                                                                                    |
| Topics           | Create partitions                                                                      | `CreatePartitions`                                                                           | Topics action, Operations                               | `topic.partitions_create`, `topic.partitions_create_validate`   | Core/gRPC/HTTP/Docker                  | done; 2026-07-15 increase/read fixture passed                                                                                                                                                                                                                                                                                                                                                                                     |
| Consumer groups  | List groups                                                                            | `ListConsumerGroups`                                                                         | Consumer Groups                                         | no                                                              | unit/manual                            | done                                                                                                                                                                                                                                                                                                                                                                                                                              |
| Consumer groups  | Coordinator, members, static IDs, assignments, offsets and lag                         | `DescribeConsumerGroup`, `ListConsumerGroupOffsets`, `ListConsumerGroupOffsetsBatch`         | Consumer Groups fleet totals and selected-group details | no member metadata/user data                                    | Core/gRPC/HTTP/WebUI                   | done; current page batched in groups of 100 with explicit unavailable state                                                                                                                                                                                                                                                                                                                                                       |
| Consumer groups  | Reset offsets                                                                          | `ResetConsumerGroupOffsets`                                                                  | Consumer Group Offsets action                           | `consumer_offsets.reset_preview`, `consumer_offsets.reset`      | unit/manual                            | done                                                                                                                                                                                                                                                                                                                                                                                                                              |
| Consumer groups  | Delete offsets                                                                         | `DeleteConsumerGroupOffset`                                                                  | Consumer Group Offsets action                           | `consumer_offsets.delete`                                       | unit/manual                            | done                                                                                                                                                                                                                                                                                                                                                                                                                              |
| Consumer groups  | Delete inactive group                                                                  | `DeleteConsumerGroup`                                                                        | Consumer Groups action, Operations                      | sanitized intent/result/reconciled                              | Core/gRPC/HTTP/Docker                  | done; 2026-07-15 destructive fixture passed                                                                                                                                                                                                                                                                                                                                                                                       |
| Consumer groups  | Remove selected static members                                                         | `RemoveConsumerGroupMembers`                                                                 | Consumer Groups action, Operations                      | sanitized instance IDs and results                              | Core/gRPC/HTTP/Docker                  | done; 2026-07-15 destructive fixture passed                                                                                                                                                                                                                                                                                                                                                                                       |
| Messages         | Bounded reads                                                                          | `ReadMessages`                                                                               | Messages                                                | no payload audit                                                | unit/manual                            | done                                                                                                                                                                                                                                                                                                                                                                                                                              |
| Messages         | Sync produce one/batch                                                                 | `ProduceMessage`, `ProduceMessageBatch`                                                      | Messages action, Operations                             | payload-free intent/result; no blind retry                      | Core/gRPC/HTTP/Docker                  | done; 2026-07-15 produce/read fixture passed                                                                                                                                                                                                                                                                                                                                                                                      |
| Messages         | Delete records before partition offsets                                                | `DeleteRecords` plus oldest-offset reconciliation                                            | Messages action, Operations                             | sanitized preview/apply/reconciled; offsets only                | Core/gRPC/HTTP/Docker                  | done; 2026-07-15 preview/apply/oldest-offset fixture passed                                                                                                                                                                                                                                                                                                                                                                       |
| ACL              | Describe ACLs                                                                          | `ListACLs`                                                                                   | ACLs                                                    | no                                                              | unit/manual                            | partial                                                                                                                                                                                                                                                                                                                                                                                                                           |
| ACL              | Bounded create batch and full-match preview/delete                                     | `CreateACLBatch`, `DeleteACL`, `ListACLs` reconciliation                                     | ACL actions, Operations                                 | sanitized create, preview/apply/reconciled                      | Core/gRPC/HTTP/build                   | done; durable/idempotent apply                                                                                                                                                                                                                                                                                                                                                                                                    |
| Quotas           | Describe client quotas                                                                 | `ListClientQuotas`                                                                           | Quotas                                                  | no                                                              | unit/manual                            | partial                                                                                                                                                                                                                                                                                                                                                                                                                           |
| Quotas           | Typed user/client-id/IP/default set/remove with validate-only                          | `AlterClientQuota`, `ListClientQuotas` reconciliation                                        | Quotas actions, Operations                              | sanitized preview/apply/reconciled                              | Core/gRPC/HTTP/build                   | done; durable/idempotent apply                                                                                                                                                                                                                                                                                                                                                                                                    |
| SCRAM            | Describe credentials and runtime capability probe                                      | `ListSCRAMCredentials`                                                                       | SCRAM                                                   | no secrets                                                      | Core/WebUI/manual                      | implemented; cached probe corrects brokers that advertise API 51 but reject it at runtime                                                                                                                                                                                                                                                                                                                                         |
| SCRAM            | Write-only upsert and selected-mechanism delete                                        | `UpsertSCRAMCredential`, `DeleteSCRAMCredential`, `ListSCRAMCredentials` reconciliation      | SCRAM actions, Operations                               | sanitized intent/result/reconciled, no password                 | Core/gRPC/HTTP/build                   | done; durable/idempotent metadata target; actions are disabled when the runtime probe returns `unsupported_by_cluster`                                                                                                                                                                                                                                                                                                            |
| Reassignment     | List partition reassignments and estimated progress                                    | `ListPartitionReassignments`, `DescribeLogDirs`                                              | Reassignments                                           | no                                                              | Core/gRPC/HTTP/WebUI/Docker            | done; 2026-07-15 progress and WebUI estimate fixture passed                                                                                                                                                                                                                                                                                                                                                                       |
| Reassignment     | Metadata-derived preview, stale-preview guard, durable alter/cancel and reconciliation | `PlanPartitionReassignment`, `AlterPartitionReassignments`, `CancelPartitionReassignments`   | Reassignments and Operations                            | sanitized preview/start/cancel/reconciled events                | Core/gRPC/HTTP/Docker                  | done; 2026-07-15 three-broker alter/cancel fixture passed                                                                                                                                                                                                                                                                                                                                                                         |
| Reassignment     | Throttling display for reassignment writes                                             | not exposed by Sarama `ClusterAdmin.AlterPartitionReassignments`, which returns only `error` | none                                                    | no                                                              | source-checked against Sarama v1.50.3  | deferred                                                                                                                                                                                                                                                                                                                                                                                                                          |
| Leadership       | Preferred leader election with durable reconciliation                                  | `ElectLeaders(PreferredElection)`                                                            | Topics action and Operations                            | sanitized intent/result/reconciled events                       | unit/Core/gRPC/HTTP/Docker             | done; 2026-07-15 runtime rotated replicas, forced a non-preferred leader and reconciled the leader back to the first replica                                                                                                                                                                                                                                                                                                      |
| Leadership       | Unclean leader election                                                                | `ElectLeaders(UncleanElection)`                                                              | Topics action, Operations                               | sanitized intent/result plus data-loss confirmation             | Core/gRPC/HTTP/Docker                  | done/default-deny; isolated 2026-07-15 run proved scoped custom-role authorization, leaderless recovery and stale-replica data loss; a timeout was retained as `outcome_unknown` and confirmed only from broker state without blind retry                                                                                                                                                                                         |
| Cluster features | Supported/finalized levels                                                             | broker `ApiVersionsResponse v3` (no public Sarama `DescribeFeatures`)                        | Features                                                | no                                                              | Core/gRPC/HTTP/Docker                  | done; Kafka 4.0 destructive profile verified common broker ranges and finalized levels on 2026-07-15                                                                                                                                                                                                                                                                                                                              |
| Cluster features | Preview/update/reconcile                                                               | patched vendored `ClusterAdmin.UpdateFeatures` v1                                            | Features and Operations                                 | sanitized preview/intent/result/reconciled events               | Core/durable/gRPC/HTTP/protocol/Docker | done; fresh 2026-07-15 Kafka 4.0 run passed atomic `metadata.version` + `transaction.version` batch downgrade/restore and `transaction.version` downgrade, upgrade, deletion and restoration; MockBroker top-level-error/per-feature-result coverage proves partial results survive transport and durable persistence, while the lost-response fixture proves typed `outcome_unknown` with exactly one request and no blind retry |
| Storage          | Broker log directories, replica sizes/lag/future placement and directory capacity      | `DescribeLogDirs`                                                                            | Brokers Storage view                                    | no                                                              | Core/gRPC/HTTP/browser smoke           | done; bounded broker fan-out and cursor page                                                                                                                                                                                                                                                                                                                                                                                      |
| Storage          | Broker log-dir movement for replicas                                                   | no public Sarama `ClusterAdmin` write method for `AlterReplicaLogDirs` in v1.50.3            | none                                                    | required                                                        | source-checked against Sarama v1.50.3  | deferred                                                                                                                                                                                                                                                                                                                                                                                                                          |
| Transactions     | Transaction diagnostics                                                                | no stable Sarama ClusterAdmin list/describe transaction API in v1.50.3                       | Diagnostics                                             | no                                                              | planned                                | deferred                                                                                                                                                                                                                                                                                                                                                                                                                          |
| Diagnostics      | API versions and compatibility                                                         | `ListAPIVersions`                                                                            | Brokers details and feature gates                       | no                                                              | Core/gRPC/HTTP/browser smoke           | done                                                                                                                                                                                                                                                                                                                                                                                                                              |

Message reads always target one explicit partition and retain row, aggregate
byte and request-timeout limits. HTTP responses always preserve exact base64
bytes and may add operator-selected UTF-8 or compact JSON text. Invalid text or
JSON is reported per key/value/header without replacing the original bytes.
Decoded values are never added to logs or audit events, and WebUI previews are
truncated before insertion into the DOM.

The vendored consumer bridge also preserves the containing batch compression
codec and Kafka timestamp type (`create-time` or `log-append-time`) on each
`ConsumerMessage`. Upstream Sarama otherwise discards those batch attributes
before Kafka Menu maps records into its bounded read model. This patch carries
metadata only and never retains an additional payload copy.

## Kafka Cluster Authentication And Authorization

Cluster authentication here means Kafka broker, KRaft and optional ZooKeeper
connectivity. It is not application login and does not bring back Keycloak/OIDC.

| Area         | Feature                                                                                                         | Service method                                                                    | UI surface                                        | Audit                                        | Tests                      | Status                                                                                                                                          |
| ------------ | --------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------- | ------------------------------------------------- | -------------------------------------------- | -------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| Transport    | PLAINTEXT explicit insecure mode                                                                                | default when TLS/SASL are disabled                                                | Cluster editor, Diagnostics                       | no secrets                                   | manual                     | done                                                                                                                                            |
| Transport    | TLS with CA/certificate settings                                                                                | `SaramaAdminFactory` TLS config builder                                           | Cluster editor, Diagnostics                       | no secrets                                   | unit                       | partial                                                                                                                                         |
| Transport    | mTLS client certificate auth                                                                                    | `SaramaAdminFactory` TLS config builder                                           | Cluster editor, Diagnostics                       | no secrets                                   | unit                       | partial                                                                                                                                         |
| Certificates | Managed CA/client-certificate/key volume with add/replace/delete only                                           | `secrets.CertificateVolume`                                                       | Certificate management, Cluster editor            | logical IDs only                             | unit/integration/manual    | partial                                                                                                                                         |
| SASL         | SASL/PLAIN                                                                                                      | `SaramaAdminFactory` secret resolver and candidate override                       | Cluster editor, Diagnostics                       | sanitized cluster audit                      | unit/integration           | done                                                                                                                                            |
| SASL         | SASL/SCRAM-SHA-256 and SCRAM-SHA-512                                                                            | `SaramaAdminFactory` SCRAM client generator and candidate override                | Cluster editor, Diagnostics                       | sanitized cluster audit                      | unit/integration           | done                                                                                                                                            |
| SASL         | SASL/OAUTHBEARER client credentials with token reuse/refresh                                                    | `SaramaAdminFactory` refreshable provider, secret resolver and candidate override | Cluster editor, Diagnostics                       | sanitized cluster audit; no tokens           | unit/Core/Web build/Docker | done; Kafka 4.0.0 + Keycloak 26.3.2 listener-scoped broker matrix passed 2026-07-15, including JWT/JWKS validation and invalid-secret redaction |
| SASL         | SASL/GSSAPI/Kerberos                                                                                            | `SaramaAdminFactory` secret resolver and managed Kerberos path resolver           | Cluster editor, Connection Materials, Diagnostics | sanitized cluster/material audit; no secrets | unit/Core/Web build/Docker | done; disposable MIT KDC + Kafka 4.0.0 password/keytab/ccache matrix passed 2026-07-15 with invalid credential/material rejection               |
| Vendors      | Cloud/vendor auth providers such as AWS MSK IAM                                                                 | planned provider interface                                                        | Cluster editor, Diagnostics                       | no secrets                                   | planned                    | deferred                                                                                                                                        |
| ACL          | Broker-side ACL denial diagnostics                                                                              | API error mapping and operator hints                                              | Diagnostics                                       | no                                           | planned                    | deferred                                                                                                                                        |
| KRaft        | Broker/controller listener and security protocol diagnostics                                                    | API versions and broker metadata only                                             | Diagnostics                                       | no secrets                                   | unit/manual                | partial                                                                                                                                         |
| ZooKeeper    | Optional legacy ZooKeeper TLS/SASL/Digest diagnostics                                                           | not required for normal Kafka operations                                          | Diagnostics                                       | no secrets                                   | planned                    | deferred                                                                                                                                        |
| Secrets      | PostgreSQL secret storage for passwords, tokens, logical TLS material IDs and Kerberos refs; PEM is volume-only | `Store.UpsertKafkaSecret`, `Store.GetKafkaSecret`                                 | Cluster editor                                    | required, no secrets                         | PostgreSQL integration     | partial                                                                                                                                         |
| Secrets      | Optional OS secret storage backend                                                                              | planned                                                                           | Cluster editor                                    | required, no secrets                         | planned                    | deferred                                                                                                                                        |

## Schema Registry

Schema Registry is not a Sarama API. It will use a dedicated REST client and
per-cluster endpoint settings.

| Area          | Feature                                     | Service method                                      | UI surface                      | Audit                                            | Tests       | Status  |
| ------------- | ------------------------------------------- | --------------------------------------------------- | ------------------------------- | ------------------------------------------------ | ----------- | ------- |
| Connection    | Endpoint settings and basic subjects health | `schemaregistry.Service.ListSubjects`               | Cluster editor, Schema Registry | no                                               | unit/manual | partial |
| Subjects      | List subjects                               | `schemaregistry.Service.ListSubjects`               | Schema Registry                 | no                                               | unit/manual | partial |
| Subjects      | Subject versions                            | `schemaregistry.Service.ListSubjectVersions`        | Schema Registry details         | no                                               | unit/manual | partial |
| Schemas       | Schema by subject/version                   | `schemaregistry.Service.GetSchema`                  | Schema Registry details         | no                                               | unit/manual | partial |
| Compatibility | Read compatibility                          | `GetGlobalCompatibility`, `GetSubjectCompatibility` | Schema Registry details         | no                                               | unit/manual | partial |
| Compatibility | Update compatibility                        | `UpdateCompatibility`                               | Schema Registry action          | `schema.compatibility_update`                    | unit/manual | done    |
| Schemas       | Register schema                             | `RegisterSchema`                                    | Schema Registry action          | `schema.register`                                | unit/manual | done    |
| Schemas       | Delete version/subject                      | `DeleteSubjectVersion`, `DeleteSubject`             | Schema Registry action          | `schema.version_delete`, `schema.subject_delete` | unit/manual | done    |
| Formats       | Avro, JSON Schema, Protobuf display         | raw schema display with `schemaType`                | Schema detail                   | no                                               | unit/manual | partial |

## ksqlDB / kSQL

ksqlDB is not a Sarama API. It will use a dedicated REST client and per-cluster
endpoint settings.

| Area       | Feature                                                              | Service method                                             | UI surface               | Audit                  | Tests       | Status   |
| ---------- | -------------------------------------------------------------------- | ---------------------------------------------------------- | ------------------------ | ---------------------- | ----------- | -------- |
| Connection | Server info and health                                               | `ksqldb.Service.ServerInfo`                                | kSQL                     | no                     | unit/manual | partial  |
| Metadata   | `SHOW STREAMS`, `SHOW TABLES`, `SHOW TOPICS`                         | `ksqldb.Service.ListMetadata`                              | kSQL                     | no                     | unit/manual | partial  |
| Metadata   | `SHOW QUERIES`, query status                                         | `ksqldb.Service.ListMetadata`                              | kSQL                     | no                     | unit/manual | partial  |
| Metadata   | `DESCRIBE`, `EXPLAIN`                                                | `DescribeSource`, `ExplainQuery`                           | kSQL detail              | no                     | unit/manual | partial  |
| Queries    | Bounded pull query                                                   | `PullQuery`                                                | kSQL action              | no payload audit       | unit/manual | done     |
| Editor     | ksqlDB syntax highlighting, line numbers, formatting and local draft | browser-only                                               | kSQL `SQL editor` action | no                     | WebUI smoke | done     |
| Queries    | Push query preview with cancel                                       | streaming query UX and cancellation model required         | kSQL query runner        | no payload audit       | planned     | deferred |
| DDL        | Create/drop streams and tables                                       | requires separate web DDL designer and stronger validation | kSQL actions             | required               | planned     | deferred |
| Queries    | Terminate persistent query                                           | `TerminateQuery`                                           | kSQL action              | `ksql.query_terminate` | unit/manual | done     |

## Kafka Connect

Kafka Connect uses the bounded REST client in `internal/kafkaconnect`. Saved
connector configuration values are never retrieved or rendered. Create and
replace accept a complete write-only configuration; audit records only sorted
configuration key names. The editor is form-first: it loads safe field
definitions from the selected installed plugin, renders typed and grouped
controls, and supports additional `key=value` rows. JSON is limited to a
collapsed advanced import that populates the visible form; current values,
plugin defaults and secret values are never returned to the browser.

| Area       | Feature                                                                                       | Service method                       | UI surface                      | Audit                         | Tests                       | Status |
| ---------- | --------------------------------------------------------------------------------------------- | ------------------------------------ | ------------------------------- | ----------------------------- | --------------------------- | ------ |
| Connectors | Names, type, worker and task health; no config or trace retrieval                             | `ListConnectors`                     | Kafka Connect                   | no                            | unit/Docker/Web build       | done   |
| Plugins    | Installed connector plugins                                                                   | `ListPlugins`                        | Kafka Connect details           | no                            | unit/Docker/Web build       | done   |
| Validation | Validate configuration and return value-free typed field definitions from an installed plugin | `ValidateConfig`                     | form-first configuration editor | no values recorded            | unit/runtime/WebUI          | done   |
| Lifecycle  | Create and replace complete configuration                                                     | `CreateConnector`, `UpdateConnector` | Kafka Connect action bar        | intent/result, key names only | Docker/Web build            | done   |
| Control    | Pause, resume, stop and restart connector/tasks                                               | lifecycle methods                    | Kafka Connect action bar        | required                      | destructive lifecycle smoke | done   |
| Delete     | Delete connector                                                                              | `DeleteConnector`                    | confirmed danger action         | required                      | destructive lifecycle smoke | done   |

Mutations require the matching `kafka_connect.create`, `update`, `delete` or
`control_state` capability, a writable cluster, exact connector
name confirmation and a durable idempotency key stored in the common operations
journal. Integration verification must remove any temporary connector it
creates.

## Connection policy

Kafka Menu capabilities do not provision or bypass broker authorization. See
[`kafka-permissions.md`](../security/kafka-permissions.md) for the protocol-level Kafka ACL
matrix covering every read/write workflow in this inventory.

Kafka Menu persists a bounded operator-facing subset of Sarama connection
settings per cluster: client ID, rack ID, metadata refresh frequency, metadata
retry count/backoff and dial/read/write timeouts. Zero values select conservative
server/Sarama defaults. The API uses integer milliseconds and enforces these
bounds before candidate connection preflight:

- metadata refresh: default or 10 seconds through 24 hours;
- metadata retries: default or 1 through 20;
- metadata backoff: default or 10 milliseconds through 1 minute;
- network timeouts: request-timeout default or 100 milliseconds through 2 minutes.

Metadata auto topic creation is always disabled. The browser cannot override
full-metadata/single-flight internals, local addresses, custom backoff functions
or arbitrary dialers.

SOCKS5 is not exposed yet. Sarama accepts an injected `proxy.Dialer`, not a
serializable proxy policy. Supporting it safely requires a managed proxy
endpoint plus write-only username/password secret type and a server-created
dialer. Browser-supplied server paths, credentials and arbitrary dialer code are
prohibited.

## Produce policy

Producer reliability and payload limits are persisted separately from Kafka
connectivity. Empty stored values select conservative server defaults:

- acknowledgements: all in-sync replicas (`all`), or explicitly leader-only
  (`local`) when idempotence is disabled;
- idempotence: enabled by default, with all acknowledgements, at least one
  retry and one in-flight request per connection;
- retries: 3 by default, configurable from 1 through 20;
- retry backoff: 100 ms by default, bounded from 10 ms through 1 minute;
- compression: none, gzip, snappy, lz4 or zstd;
- automatic partitioning: hash or random; manual policy requires an explicit
  partition on every record;
- record payload: 1,000,000 bytes by default, bounded through 10 MiB;
- request payload: 10 MiB by default, at least the record limit and at most
  100 MiB.

Core counts key, value and header bytes before opening a producer. Batch
requests remain limited to 100 records. HTTP/browser message requests do not
contain policy override fields, and Sarama's process-global request limit is
never mutated per cluster.

The browser bridge accepts standard-base64 key/value/header bytes, with an
optional explicit partition and RFC3339 timestamp. Its 16 MiB JSON body limit
allows the default 10 MiB binary request after base64 expansion while Core
still enforces the configured binary limits. The contextual WebUI supports
UTF-8 or base64 input for one record or a bounded JSON batch and requires the
operator to type the selected topic name before submission.

## Local Integration Environment

Local web stack with Kafka, PostgreSQL 18, Keycloak, Schema Registry, ksqlDB and
the Kafka Menu server:

```powershell
docker stack deploy --resolve-image never -c docker\docker-service.yml kafkamenu
```

## Partition Reassignment Manual Verification

Use the three-broker Swarm cluster because partition reassignment needs real
multiple brokers.

1. Start the cluster:

   ```text
   docker stack deploy --resolve-image never -c docker\docker-service.yml kafkamenu
   ```

2. In Kafka Menu, configure or select a cluster with bootstrap servers:

   ```text
   localhost:9092,localhost:9094,localhost:9096
   ```

3. Create or select a non-internal topic with replication factor greater than
   one. Use only real topic metadata shown by the `Topics` and `Topic Details`
   screens.

4. Open `Reassignments` and click `Preview Reassignment`. The dialog must load
   topic names from Kafka, partitions from selected topic metadata, and broker
   ids from the active cluster. No example topic, partition, broker, replica or
   risk fields should be visible.

5. Select one or more partitions, change target replicas using only loaded
   broker ids, and run preview. The preview table must show only real current
   replicas, target replicas, adding replicas and removing replicas.

6. Apply the reassignment on a write-enabled cluster. Confirm that Kafka Menu
   writes `partition_reassignment.alter` audit events without message values or
   secrets.

7. Verify that the `Reassignments`, `Topics`, `Topic Details` and `Brokers`
   views update through watcher/ForceRefresh behavior after apply. If Kafka does
   not expose the changed metadata before the first timeout, the watcher should
   keep polling with backoff instead of requiring manual refresh.

8. If an active reassignment remains visible, use `Cancel Reassignment`, select
   real rows from the active reassignment table, confirm the operation, and
   verify `partition_reassignment.cancel` audit events.

9. Stop the cluster when verification is finished:

   ```text
   docker stack rm kafkamenu
   ```

Host endpoints:

- Kafka cluster: `localhost:9092,localhost:9094,localhost:9096`;
- Schema Registry: `http://localhost:8081`;
- ksqlDB: `http://localhost:8088`.

Read-only Kafka integration tests:

```powershell
$env:KAFKAMENU_INTEGRATION_KAFKA_BOOTSTRAP = "localhost:9092,localhost:9094,localhost:9096"
go test ./internal/kafka -run TestIntegrationSarama -count=1
Remove-Item Env:\KAFKAMENU_INTEGRATION_KAFKA_BOOTSTRAP
```
