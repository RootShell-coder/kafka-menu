# AKHQ/Kafbat feature parity

Kafka Menu adapts operator workflows, not implementation code or visual assets.
The Go services, Keycloak identity boundary, local authorization model and dark
operations-console visual language remain project-specific.

| Reference capability         | Kafka Menu equivalent                                                                                    | Deliberate difference or current limit                                                                                |
| ---------------------------- | -------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------- |
| Cluster overview             | Six compact health/metadata cards and paged topics                                                       | Cards stay in one row when space permits and wrap as whole units.                                                     |
| Multiple clusters            | Principal-bound session cluster selection                                                                | Kafka, Schema Registry, ksqlDB, Connect and watchers switch independently per user session; no global active cluster. |
| Broker diagnostics           | Persisted node health, log dirs, replicas, lag, leaders and skew                                         | Read handlers use PostgreSQL snapshots and never block on Kafka.                                                      |
| Topic browser                | Paged topics plus overview, partitions, configuration, messages and consumer groups                      | Topics and messages share one coherent workspace.                                                                     |
| Topic creation/configuration | Guided create and configuration wizard with inherited/current values and preview diff                    | Advanced overrides remain available as `name=value`, not raw JSON.                                                    |
| Message consume              | Bounded oldest/newest reads, live tail, server filters, Raw/Base64/Text/Pretty JSON/Avro views           | Expanded key/value is inline and persistent; details pane intentionally shows metadata/Base64 only.                   |
| Message produce              | Single/batch produce, headers, partition/timestamp and Schema Registry encoding preview                  | Browser-local current time is prefilled but remains editable.                                                         |
| Data masking                 | Server-side bounded rules, preview and audited unmasked reads                                            | Payloads never enter audit records.                                                                                   |
| Consumer groups              | Paged groups, member assignments, offsets/lag, local lag timeline and stalled detection                  | Reset/delete workflows require signed preview and exact confirmation.                                                 |
| ACLs, quotas and SCRAM       | Paged governance workspaces with granular capability checks and previews                                 | Kafka ACL/credentials remain the lower enforcement boundary.                                                          |
| Reassignments and leadership | Durable reassignment, preferred/unclean election and operation progress                                  | Data-loss actions are separated and explicitly confirmed.                                                             |
| Schema Registry              | Subjects, versions, compatibility, references, schema ID lookup, diff/edit/register/delete               | Endpoint selection is isolated per selected cluster and user session.                                                 |
| ksqlDB                       | Object browser, pull/push queries, SQL highlighting, pause/resume/stop and statements                    | Rows/bytes/time are always bounded by the selected endpoint policy.                                                   |
| Kafka Connect                | Endpoints, worker health, connectors/tasks/config validation, lifecycle, topics and offsets              | Saved connector secrets/config are not read back into editors.                                                        |
| Connect plugins              | Installed-plugin view plus upload/preview/install/update/remove from a vendor-neutral ZIP                | Kafka Menu never downloads or displays Confluent Hub/Marketplace catalogs.                                            |
| Users and authorization      | Searchable users, inline expansion, role sets, groups, cluster assignment and effective-access simulator | Keycloak authenticates identity only; Kafka Menu stores authorization. Bulk user mutations are intentionally absent.  |
| Audit                        | Paged and streamed sanitized audit events                                                                | Local PostgreSQL audit is operational history, not a tamper-proof external ledger.                                    |
| Saved views/search           | Principal+cluster+screen scoped table views and command palette                                          | Preferences stay in the browser and never affect another operator.                                                    |
| Responsive shell             | Left navigation, action bar, table and persistent/overlay details pane                                   | The pane becomes an overlay on narrow screens instead of reserving empty space.                                       |

Deferred capabilities are not represented as disabled production controls until
their security and operational boundaries are implemented.
