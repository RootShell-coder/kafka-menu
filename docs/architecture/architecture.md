# Architecture

## System Context

Kafka Menu is an operations console, not a Kafka security boundary. It
authenticates operators, evaluates application capabilities and cluster
assignments, then connects to Kafka with the credentials stored for the selected
cluster. Kafka ACLs and those Kafka credentials remain the final enforcement
layer.

```text
Browser
  | HTTP/JSON + SSE, session cookie, CSRF header
  v
Traefik (production) or published Docker port (local)
  |
  v
Kafka Menu Go server
  |-- identity/access/audit ---- PostgreSQL 18
  |-- cluster/session state ---- PostgreSQL 18
  |-- Kafka core -------------- Kafka brokers (Sarama)
  |-- platform clients -------- Schema Registry / ksqlDB
  |-- write-only materials ---- mounted certificate/Kerberos volumes
  `-- OIDC authorization flow - Keycloak
```

## Runtime Components

| Component | Responsibility |
| --- | --- |
| `cmd/kafkamenu-server` | Configuration, dependency wiring, middleware, health and process lifecycle. |
| `internal/httpapi` | HTTP transport, DTO mapping, sessions, CSRF, capability gates and SSE. |
| `internal/grpcapi` | Transport-independent typed service shape used by the protobuf migration. |
| `internal/kafka` | UI-independent Kafka Core, Sarama configuration, limits and typed results. |
| `internal/operations` | Idempotent durable Kafka mutation lifecycle and reconciliation. |
| `internal/brokermonitor` | Request-independent per-node Kafka probes and individual PostgreSQL status updates. |
| `internal/access` | Built-in/custom groups, capabilities, scope and readonly decisions. |
| `internal/identity` | Local-root and Keycloak OIDC sessions. Keycloak is identity-only. |
| `internal/storage` | PostgreSQL migrations and repositories. SQLite is unsupported. |
| `internal/secrets` | Write-only managed material on mounted volumes. |
| `internal/audit` | Sanitized audit event construction. |
| `internal/schemaregistry`, `internal/ksqldb` | Bounded platform clients. |
| `web` | Lightweight presentation, no Core or authorization decisions. |

## Dependency Rules

- Core packages never import `internal/httpapi` or `web`.
- Presentation does not decide authorization; disabled buttons are only UX.
- Every server write checks capability and cluster readonly policy before Core.
- Every Kafka call receives `context.Context`, timeout and bounded inputs.
- Secrets never cross read APIs, exports, logs, operation targets or audit.
- Active cluster selection is keyed by authenticated session, not process-global
  state.

## Read Flow

1. Middleware resolves local-root or OIDC session.
2. OIDC principals are resolved to a locally managed Kafka Menu group.
3. Session selection resolves the active, enabled and assigned cluster.
4. Route and target capability checks run on the server.
5. Core loads write-only connection material and executes a bounded call.
6. HTTP maps typed results to JSON; SSE watchers publish changed snapshots.

### Broker Diagnostics Read Model

`GET /api/v1/brokers` is deliberately different from ordinary live Kafka read
routes. It reads broker topology and node health only from PostgreSQL and never
calls Kafka or starts a refresh. This keeps the diagnostic node list available
while cluster metadata is slow, leaderless or unavailable.

The process-level broker monitor refreshes this read model independently. Each
known node gets its own bounded protocol probe and its own PostgreSQL UPDATE.
Probe and database-write contexts are separate, so a network timeout cannot
cancel persistence of that node's offline result. Cluster test and Overview
metadata calls may update the known topology, but failed calls never clear the
persisted list. Scheduled cycles run 30 seconds after the previous cycle. A
node is stored as offline when its protocol probe does not answer within 6
seconds.

After the independent node probes, the monitor may issue one bounded
cluster-level `DescribeLogDirs` request for nodes confirmed online in that
cycle. Replica count, replica bytes and available disk-capacity fields are then
written with one independent PostgreSQL UPDATE per broker. Topology UPSERTs
change only identity/address/controller fields and preserve these diagnostics.
The HTTP route reads the persisted metric snapshot; it never waits for this
Kafka request.

After rendering the stored snapshot, WebUI calls the separate
`POST /api/v1/brokers/refresh` endpoint. The endpoint only queues the active
cluster for the monitor and returns `202`; it does not alter the GET read path.
Repeated pending triggers for the same cluster are coalesced, and a forced
cycle resets the 30-second schedule to avoid an immediate duplicate cycle.

All authoritative metadata paths obtain controller identity directly from the
Kafka `DescribeCluster` response. The returned controller ID is applied and
persisted immediately; node probe status is never used to infer it. A failed
request does not rewrite controller flags and leaves the last successful
PostgreSQL snapshot available to Brokers.

## Write Flow

1. Browser obtains a signed CSRF token from a safe API response.
2. Preview validates capability, readonly policy, feature support and target.
3. Destructive workflows issue a short-lived signed preview and exact
   confirmation text.
4. Apply requires the `Idempotency-Key` header (or the protobuf field on the
   future gRPC transport).
5. A sanitized PostgreSQL operation record is created before Kafka mutation.
6. Core returns typed per-target status: success, partial, failed or
   outcome-unknown.
7. Reconciliation observes Kafka state and terminalizes deferred operations.
8. Intent/result/reconciled audit events never contain secret or message bytes.

## Session And Cluster Isolation

The selected cluster belongs to one authenticated session. Switching it
cancels that session's watchers and cannot change another user's Kafka, Schema
Registry or ksqlDB context. Admin/root can see all enabled clusters; other users
must have an explicit cluster assignment.

Schema Registry, ksqlDB and Kafka Connect connections are normalized
`platform_endpoints` records owned by a cluster. The `clusters` table contains
Kafka connection data only; legacy single-URL columns are migrated into default
endpoint records and then removed. Each session selects an enabled endpoint per
platform independently. Endpoint URLs and local Basic/Bearer credentials are
write-only outside privileged cluster export, and credential values/references
never cross API, audit or WebUI boundaries.

Kafka Connect uses the same session-scoped endpoint selection. The workspace
shows the selected endpoint on every connector, reads safe worker version,
commit and Kafka cluster identity, and exposes optional REST capabilities as
supported, unsupported or unknown. Vendor version strings are not treated as
Apache Kafka versions, so optional APIs remain unknown until explicitly
probed by their bounded workflow.

The initial Kafka Connect load retrieves endpoint, worker and plugin context.
Periodic watcher and post-mutation convergence then request connector status
only. Connector rows are reconciled by name so unchanged DOM nodes and the
operator's selection remain stable. The API derives a safe lifecycle and failed
task count from Connect states; raw task traces are not returned, while an
optional external task-log link provides diagnostics.

Kafka Menu does not fetch or display the Confluent Hub/Marketplace catalog and
does not download plugin archives from any vendor. The Plugins workspace reads
only worker-local managed manifests for the worker selected by the user's
session. An operator supplies the owner ID, plugin name, version and one bounded
ZIP obtained independently from any vendor.

Each Kafka Connect platform endpoint may also keep an optional write-only task
log URL template containing `{connector}` and `{task}`. The template remains in
PostgreSQL and is never returned by the endpoint-management API. Connector
status responses expose only expanded HTTP(S) links for concrete tasks, without
credentials or connector configuration values.
The worker-local manager validates archive paths, expanded size and the presence
of connector JARs, prepares the archive with a digest and installs it atomically
only after a signed preview and exact confirmation. Confluent `manifest.json`
metadata is optional and, when present, must agree with the operator-supplied
owner, name and version. Kafka Menu writes its own public component manifest so
installed versions, updates and removals remain available without an external
catalog. No runtime path invokes an upstream plugin metadata or archive request.

Connector offsets remain owned by the session-selected Connect endpoint. The
HTTP boundary maps arbitrary Connect partition/offset objects to bounded typed
field lists so the browser does not need a whole-object JSON editor and cannot
round large numeric positions. Mutation preview tokens bind the principal,
Kafka cluster, Connect endpoint, connector, requested digest and current
digest. Apply rechecks connector state and the current digest, then records a
durable idempotent operation and verifies the resulting offsets without
placing offset payloads in audit events.

## Deployment Boundary

Watcher scheduling, the session resource cache, render-delta rules and the
decision not to add Redis are specified in [performance.md](performance.md).

Local development uses Docker Swarm. Production targets Kubernetes behind
Traefik. Traefik terminates TLS and forwards only from configured trusted proxy
ranges. PostgreSQL and mounted material volumes are persistent. Kubernetes
manifests are intentionally secondary to the current Docker development path.
