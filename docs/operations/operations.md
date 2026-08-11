# Operations Guide

## Process Endpoints

| Endpoint       | Meaning                                                    |
| -------------- | ---------------------------------------------------------- |
| `GET /healthz` | Process is serving HTTP. No dependency check.              |
| `GET /readyz`  | PostgreSQL plus configured optional Kafka/platform checks. |

Readiness uses an explicit/default readiness cluster and never an authenticated
user's session selection. Configure `READINESS_REQUIRE_*` according to rollout
policy; keeping platform checks optional prevents an unrelated ksqlDB outage
from removing the Kafka console unless that dependency is mandatory.

## Startup And Shutdown

Startup validates configuration, opens PostgreSQL, applies embedded migrations,
initializes Keycloak discovery when enabled, opens managed volumes, seeds the
initial cluster once and starts the durable reconciler. Invalid required auth or
secret configuration fails closed.

SIGTERM/SIGINT starts bounded HTTP shutdown, cancels SSE watchers, stops the
operation reconciler and closes Kafka/storage resources. Kubernetes termination
grace must exceed the server shutdown timeout.

## Durable Operations

Kafka writes are recorded in PostgreSQL before execution. Important states:

| State                     | Meaning                                                                    |
| ------------------------- | -------------------------------------------------------------------------- |
| `requested`               | Persisted, not yet executing.                                              |
| `running`                 | Kafka call in progress.                                                    |
| `submitted`               | Kafka accepted asynchronous work.                                          |
| `succeeded`, `reconciled` | Requested state confirmed.                                                 |
| `partial`                 | Some targets failed. Inspect target results.                               |
| `failed`                  | Known failure.                                                             |
| `outcome_unknown`         | Timeout/restart left broker outcome uncertain. Inspect state before retry. |
| `cancelled`               | Operation was terminalized, for example during cluster deletion.           |

The reconciler processes recoverable records in bounded batches. Deleting a
cluster atomically cancels its recoverable records. A legacy orphan whose
cluster is already absent is marked failed so it cannot starve the queue.

## Audit

Audit captures timestamp, principal, session, request ID, remote address,
effective group, capability decision, cluster, operation, target and sanitized
result. PostgreSQL audit is operational history, not tamper-proof centralized
logging. Export to a protected central sink when compliance requires stronger
integrity or retention.

Never enable payload logging around Kafka messages or secret endpoints.

## Backup And Restore

Back up together:

1. PostgreSQL database;
2. certificate named volume;
3. Kerberos named volume;
4. deployment configuration and external secret references.

Database and volumes form one logical consistency set because PostgreSQL stores
logical material references. Restore with the same file ownership (`0700`
directories, `0600` files), then run readiness and cluster connection tests.
Raw PostgreSQL backups are sensitive because interim secret storage is
plaintext by accepted project policy.

## PostgreSQL Upgrade

The PostgreSQL 18 image mounts `/var/lib/postgresql`, not
`/var/lib/postgresql/data`. Major upgrades require `pg_upgrade` or logical
dump/restore; changing the image tag does not upgrade an existing data volume.

## Incident Checks

For watcher stalls or visible refresh latency, capture the bounded document
`data-*` diagnostics described in [performance.md](../architecture/performance.md). They expose
resource categories and counters only, never URLs containing object IDs,
payloads, query text, principals or secrets.

1. Check `/healthz` and `/readyz` separately.
2. Inspect server logs by request ID without enabling secret payloads.
3. Check active cluster Online/Offline diagnostics and typed technical details.
4. Inspect durable Operations before repeating any write.
5. Verify Kafka ACL and connection credentials independently from Kafka Menu
   role capability.
6. For OIDC failure, compare public URL, issuer, redirect URI, trusted proxies
   and cookie Secure behavior.
7. For certificate replacement failure, the old material remains active; check
   the bounded candidate connection error.

## Apache Kafka References

Use the [Apache Kafka documentation index](../reference/kafka-documentation.md)
for version-specific broker configuration, operations, KRaft, monitoring and
security behavior.

## Local Verification

Build commands, local ports and lifecycle commands are documented for the
[local Docker Swarm environment](swarm-deployment.md) and the complete
[Docker Swarm stack](swarm-deployment.md). Never run local verification or
mutation checks against production clusters.
