# API Design

Kafka Menu must keep the Kafka/storage/audit core independent from any UI.
The web UI is only one presentation layer over a typed API.
Frontend stack and source layout decisions are documented in
`docs/architecture/frontend-stack.md`.

## Direction

Use gRPC as the primary backend API shape for typed, high-volume operations.
Traefik supports exposing gRPC services over h2c or HTTPS, so the deployment can
route gRPC traffic without changing the core service model.

Browser access should use one of these paths:

- gRPC-Web through Traefik when the frontend stack is ready for it;
- a thin HTTP/JSON bridge for screens where browser tooling or debugging is more
  useful;
- server-sent events or gRPC streaming for watcher-style updates.

The browser keeps one principal-bound session context through the existing SSE
metadata, audit and operation watchers. A screen refresh coordinator layers
resource reads on that context: active operational screens refresh every 5
seconds, metadata screens every 15 seconds, governance screens every 30 seconds
and low-change screens every 60 seconds. Hidden tabs use 60 seconds.

Successful user mutations request an immediate refresh barrier followed by
convergence reads after 1, 3 and 7 seconds. Refreshes are deduplicated, stale
screen requests are cancelled, and a failed attempt does not suppress later
attempts. This is intentionally stronger than waiting for the next periodic SSE
snapshot because Kafka and PostgreSQL-backed read models may become visible just
after the mutation response.

The implemented immutable session snapshots, weak ETags, render-delta policy,
bounded browser diagnostics and Redis decision are specified in
[performance.md](performance.md).

The initial `/api/v1/bootstrap` endpoint is a temporary HTTP bootstrap for the
static web shell. It must not become the core architecture.

## Current HTTP Access API

The group/capability model and OIDC principal assignment are exposed through:

- `GET /api/v1/access/capabilities`: typed capability catalog with dangerous
  and writable-cluster markers.
- `GET /api/v1/access/groups`: builtin application groups plus stored custom
  groups when storage is configured.
- `GET /api/v1/access/groups/{id}`: one builtin or stored custom group by id.
- `GET /api/v1/access/effective`: current effective capabilities for the
  authenticated principal and active cluster policy. If authentication is not
  configured, the development principal is `local/local-admin`; its stored
  assignment is used when present, otherwise it falls back to builtin `admin`.
  Users with `user_admin.update` can pass
  `source` and `principal_id` query parameters to preview another principal.

Cluster settings use the browser bridge endpoints under `/api/v1/clusters` for
list, create, update, delete, connection test, import and export. Mutating
operations require the matching `cluster.create`, `cluster.update` or
`cluster.delete`; configuration export/import use `cluster.read_config` and
`cluster.import`. Scoped grants are
evaluated against every affected cluster ID. When authentication is configured,
management requires an authenticated principal whose local group grants that
capability. Audit payloads contain cluster identity and non-sensitive flags only,
never bootstrap servers, platform URLs or secret references.

Certificate management uses `GET/POST /api/v1/certificates` and
`PUT/DELETE /api/v1/certificates/{id}`. List and mutation responses contain
logical metadata only; uploaded PEM is write-only and is never returned.
Mutations require the matching `secret.create`, `secret.update` or
`secret.delete`, CSRF and sanitized audit events. Metadata reads require
`secret.read`. Cluster
Create/Edit reads protected logical CA/client-certificate/client-key selection
through `GET /api/v1/clusters/{id}/tls-materials`. Writes are accepted only as
the nested `tls_materials` object in the cluster Create/Edit request. The server
validates the client pair, runs a bounded candidate Kafka connection test when
connection-affecting settings change, and atomically commits cluster settings,
TLS references and audit only after that test succeeds. The standalone TLS
materials endpoint is read-only and cannot bypass preflight.

Cluster Create/Edit may include a write-only `sasl_credentials` object for
PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, OAUTHBEARER or GSSAPI. It is never returned by any
API. Omitting it on an unchanged Edit keeps the saved credential; Create and a
mechanism change require a complete replacement. Candidate credentials use a
core-only preflight override and are committed with cluster settings, TLS refs
and sanitized audit only after Kafka accepts the candidate.

GSSAPI accepts service, realm, auth type and server-managed logical references
for Kerberos config plus the selected keytab or credential cache. User/password,
keytab and ccache modes are supported. `GET /api/v1/clusters/{id}/kerberos-settings`
returns only non-secret settings and logical references needed by Edit; it never
returns username, password, file bytes or server paths. Every submitted reference
must exist in the managed Kerberos catalog with the expected material type.

OAUTHBEARER accepts only client-credentials configuration: `oauth_token_url`,
`oauth_client_id`, write-only `oauth_client_secret`, `oauth_scopes` and optional
Kafka `oauth_extensions`. Static access/refresh tokens are not accepted or
stored. The provider reuses valid tokens, refreshes before expiry, rejects HTTP
redirects and bounds token calls by the configured Kafka dial timeout.

ACL and quota screens provide versioned JSON transfer workflows over the
existing protected list and mutation APIs. ACL export uses `kafkamenu.acls`
version 1 and quota export uses `kafkamenu.quotas` version 1. Export follows all
cursor pages and contains no credentials or secret material. Import is additive:
objects absent from the file are never deleted. ACLs are submitted in bounded
durable batches after whole-file validation and confirmation. Quotas are fully
validated, previewed with Kafka `validate_only` before any apply, then applied
sequentially with unique idempotency keys. Every apply retains the existing
capability, cluster-scope, readonly, CSRF, Kafka ACL, audit and durable-operation
checks; the browser transfer layer cannot bypass them.

The Messages list remains bounded to 50 rows and 1 MiB. Selecting a key or
value cell uses the same protected read endpoint with its exact topic,
partition and offset, `limit=1` and a 10 MiB maximum. The request is cancellable
from the visible read controls and does not alter Kafka. All message reads cap
the requested window at 500 records, 10 MiB and 30 seconds even when the cluster
operation timeout is wider. Live tail can be paused or resumed without clearing
the current snapshot. Source bytes, original sizes, null/empty state and
truncation metadata are retained. Independent key/value display modes render
inline without another API request; the details pane uses Base64 only. Watcher
snapshots replace data without clearing the selected offset or expanded field.
Rendered payloads remain limited to 1 MiB and JSON highlighting creates DOM
text nodes rather than injecting payload HTML.

Message masking is applied on the server before payload filtering or delivery
to the browser. The `json_show_by_default` mode masks configured JSON paths;
`json_mask_by_default` masks every scalar except configured paths and hides
unstructured payloads. Topic rules use bounded regular expressions, JSON paths
traverse objects and arrays, and the original Base64 bytes are removed whenever
a key or value is masked. Policy load or validation failure fails closed.
Viewing original data requires the separate `message.unmask` capability and an
explicit browser action. Each unmasked read creates an audit event containing
topic, partition and bounded row limit, but never key, value, headers or other
payload material. If audit recording fails, the response contains no messages.
Server filters run against the caller-visible representation so they cannot be
used as an oracle for masked values.

Message snapshots above 100 rows use a bounded DOM window with overscan. The
scroll position selects the rendered row window while the selected
partition/offset and expanded payload remain application state. Scrolling,
watcher deltas and display-mode changes therefore do not trigger another Kafka
read and do not recreate the surrounding workspace.

Periodic screen refreshes compare compact resource projections that exclude
message payloads and other large detail bodies. Consumer-group snapshots keep
the selected group and already loaded offsets, then reconcile table rows and
cells by group ID instead of replacing the table body. Non-consumer protocols,
including Kafka Connect, retain member metadata but treat assignment bytes as
opaque. Redis is not required for browser rendering stability; it is considered
only after latency and cache-hit profiling proves a need for a shared bounded
operational cache between application replicas. Such a cache must remain
cluster-scoped and must not contain sessions, authorization decisions, secrets
or Kafka message payloads.

The Schema Registry directory loads paged subject names independently from
metadata enrichment. `GET /api/v1/schema-registry/subject-summaries` accepts at
most 100 subjects from the visible page, uses four workers and a five-second
total timeout, and returns partial row errors plus an online/degraded endpoint
state. The browser keeps successful summaries for 60 seconds, cancels the
background request on screen changes and never clears an existing subject,
selected version or schema editor while a refresh is in flight.

The selected subject expands into an inline, full-width schema workspace. It
keeps bounded per-subject/version snapshots and a browser-persisted Raw,
Canonical, Side-by-side or Unified diff representation. Global ID lookup uses
`GET /api/v1/schema-registry/schemas/ids/{id}` and returns every navigable
subject/version binding. Forward references come from the selected schema;
`GET /api/v1/schema-registry/subjects/{subject}/versions/{version}/referenced-by`
resolves at most 32 reverse reference IDs into deduplicated subject/version
bindings within one request timeout. Schema source rendering and diff input are
bounded in the browser, and navigation never places schema source in the right
details pane.

Schema registration uses specialized Avro, JSON Schema and Protobuf editors.
The server validates syntax, recursively resolves bounded references and checks
compatibility before issuing a short-lived HMAC preview token bound to the
principal, session-selected cluster, subject and request digest. Registration
requires the unchanged token and exact confirmation. Compatibility overrides
have separate global and subject forms; a missing subject config is represented
as explicit global inheritance and can be restored with audited `DELETE config`.
Soft and permanent version/subject deletion always verifies reverse references.
Because the Confluent-compatible API requires soft deletion before hard deletion,
Kafka Menu performs that two-step sequence server-side under one confirmed audit
operation. `GET /api/v1/schema-registry/capabilities` reports schema types and
only metadata/rule-set fields actually advertised by the selected endpoint;
features are never inferred from a configured product version. The standard API
does not advertise an undelete endpoint, so restore remains hidden with an
operator-facing explanation instead of a non-functional action.

When advertised, the schema editor exposes metadata properties, entity tags,
sensitive-property names, migration/domain rules, rule parameters and
normalization as typed form fields. Raw JSON is not required for these options.
The backend validates collection and text limits, rule kind/mode, duplicate
names and the current endpoint capabilities before issuing the preview token.
The token digest covers metadata, rule sets and normalization, while mutation
audit records only bounded counts and never the schema body or metadata values.

For a complete Confluent-wire payload the response exposes its schema ID and,
when Schema Registry is configured, resolves the schema type plus every
associated subject/version pair through `/schemas/ids/{id}` and
`/schemas/ids/{id}/versions`. Resolution is cached per read and capped at 32
unique IDs. Registry failures are attached to the affected key/value metadata
and never discard the original bytes or fail the bounded Kafka read.

Complete Confluent-wire values are decoded automatically for Avro, JSON Schema
and Protobuf. Avro uses the writer schema associated with the embedded global
ID. JSON Schema removes only the five-byte Confluent prefix before JSON
parsing. Protobuf additionally reads the signed-varint message-index path,
resolves up to 32 recursive Schema Registry references with cycle protection,
compiles the descriptor and renders the selected dynamic message as JSON.
Automatic input, schema and rendered-output sizes are each capped at 1 MiB;
the original Base64 bytes remain available for every success or failure.

Raw Avro mappings are a per-browser, per-cluster user preference. Each mapping
contains a bounded RE2 topic pattern and optional exact Schema Registry
subject/version for key and value. Matching references are sent with the
bounded read request; the server revalidates the pattern and versions, fetches
only the selected Registry schemas and never accepts filesystem paths or schema
uploads. Confluent-framed values always take precedence over a raw mapping.

The browser search is local to the retained page and includes visible metadata,
decoded/raw UTF-8 key and value, nested header names/values and schema
associations. Optional server filters for key substring, exact header plus value
substring, and a key/value JSON dot path run only after the original Kafka read
has satisfied its row, byte and time limits. JSON paths are limited to 16
object/array segments and filter values to 256 bytes; filters never expand the
Kafka window or perform a second scan.

`POST /api/v1/clusters/{id}/select` selects an enabled cluster for only the
authenticated Kafka Menu session. The server derives a non-bearer session ID;
the browser cannot submit it. Selection and sanitized audit are committed in
one PostgreSQL transaction. Kafka, Schema Registry, ksqlDB and watcher requests
use the session-selected row. Builtin root/admin can access every cluster;
other groups can list, select and address only explicitly assigned clusters.
Long-lived SSE requests remain pinned to the cluster selected when they start.
Successful selection, cluster removal/disable, assignment removal, logout or
session expiry terminates only affected streams with a typed
`session_context_invalidated` event. Streams also compare their pinned cluster
with shared PostgreSQL state on each tick so a change observed through another
application replica cannot leak mixed-cluster snapshots.

`GET/PUT/DELETE /api/v1/clusters/{id}/members` lets builtin root/admin list,
assign and remove registered Kafka Menu principals. Removal atomically clears
that principal's affected session selections. Keycloak groups and roles are not
used for this authorization.

The typed `ClusterService.SelectCluster` contract is present in
`proto/kafkamenu/v1` and `internal/grpcapi`. Its server-side adapter accepts only
the target ID; a future gRPC transport must inject the trusted session ID,
authenticated granular cluster decision and sanitized audit event through its
authorizer rather than accepting them from the client.

- `POST /api/v1/access/groups`: create or update a custom group.
- `PUT /api/v1/access/groups/{id}`: update one custom group.
- `DELETE /api/v1/access/groups/{id}`: delete one custom group. Builtin groups
  cannot be deleted.
- `GET /api/v1/access/roles` and `/roles/{id}`: list reusable roles and inspect
  resource/action permissions.
- `POST/PUT/DELETE /api/v1/access/roles`: manage audited custom roles.
- `GET /api/v1/access/principals`: bounded list of known identities together
  with all locally assigned group IDs. Supports `page_size`, opaque
  `page_token`, `filter`, `sort=username|source|groups|last_seen` and
  `order=asc|desc`; filtering covers username, subject ID, provider and profile
  IDs.
- `PUT /api/v1/access/users/{source}/{principal_id}/groups`: atomically replace
  the principal's complete group set.

These endpoints are the authorization source for UI gating and middleware
integration. OIDC only provides a validated principal (`issuer` plus `sub`);
Kafka Menu resolves that principal through the local assignment repository.
Keycloak roles and groups are not mapped to application capabilities.

The typed gRPC `AccessService` mirrors these contracts with Roles, Groups,
Users, atomic `ReplaceUserGroups`, and resource-aware
`PreviewEffectiveAccess`. The removed single-group assignment endpoint has no
compatibility reader or dual-write path.

Migration 030 converts every stored direct capability grant into a dedicated
custom role and scoped binding, preserves principal assignments, and removes
`app_groups.capability_grants_json`. Group mutations accept only
`role_bindings`; the legacy `capabilities` request field is rejected.

Known OIDC identities are recorded in `identity_principals` after a validated
callback and listed through `GET /api/v1/access/principals` for users with
`user_admin.read`. Group assignment uses the atomic Users endpoint above. OIDC
principals cannot be assigned to `root`.

State-changing access endpoints require the matching `user_admin.create`,
`user_admin.update` or `user_admin.delete`, reject unknown
capability names and record sanitized audit events when audit storage is
configured.

Role lifecycle endpoints are `GET /api/v1/access/roles/{id}/usage`,
`POST /api/v1/access/roles/{id}/clone` and
`POST /api/v1/access/roles/{id}/archive`. Archive requires the exact
`ARCHIVE ROLE {id}` confirmation. `DELETE /api/v1/access/roles/{id}` rejects a
role with active Role Set bindings. Role responses expose `version` and
`archived_at`.

Role Set responses include immutable `owner_source` and `owner_id` metadata.
Each `role_bindings` entry contains one role ID and optional arrays of cluster
and resource regex patterns. Repeating the same role in one Role Set is
rejected; clients combine its patterns in one binding. Empty bindings are
normalized to the explicit builtin `no-roles` role. This fallback grants no
permissions and makes default-deny visible in API and WebUI output.

`POST /api/v1/access/diff/role` and
`POST /api/v1/access/diff/role-set` compare a proposed definition with the
stored definition without mutating it. They return added/removed entries,
currently affected principals and a dangerous-expansion marker used for exact
WebUI confirmation. `POST /api/v1/access/simulate` evaluates a hypothetical
capability against a principal, cluster and resource and returns exact Role Set,
role and binding traces. Although these previews use POST request bodies, they
require only `user_admin.read`; CSRF remains mandatory.

Definition history is exposed by
`GET /api/v1/access/roles/{id}/versions` and
`GET /api/v1/access/groups/{id}/versions`. Restore endpoints append a new
version and never modify the selected historical snapshot. They require
`RESTORE ROLE {id} VERSION {version}` or
`RESTORE ROLE SET {id} VERSION {version}` exact confirmation and commit the
new definition and success audit event in one PostgreSQL transaction.

The typed `AccessService` contract provides list and detail methods for roles,
Role Sets and users, plus effective-access preview, single-action simulation and
role/Role Set diff. List requests accept an opaque page token, filter, sort,
field mask and bounded request timeout; cancellation propagates through the
service context to PostgreSQL. The HTTP bridge keeps equivalent typed JSON
request/response structures for WebUI use.

Effective access is the order-independent union of all matching Role Set
bindings. A request is allowed if any grant matches its capability and full
cluster/resource target; otherwise it is denied. The model has no implicit
deny entries or deny override. A known OIDC principal without assignments is a
valid authenticated principal with an empty/default-deny effective result, not
a server error.

Unsafe browser bridge methods (`POST`, `PUT`, `DELETE`, and other non-safe
methods) require CSRF protection. Safe API responses issue a signed
`kafkamenu_csrf` cookie, and the frontend mirrors that token in the
`X-KafkaMenu-CSRF` header for unsafe requests. Missing or invalid CSRF tokens
return a JSON API error with code `csrf_failed`.

## Message Produce API

Typed `MessageService.ProduceMessage` and `ProduceMessageBatch` gRPC contracts
are mirrored by `POST /api/v1/messages` and
`POST /api/v1/messages/batch`. Browser payload bytes use standard base64;
partition is optional for automatic partitioning, and batch requests contain
at most 100 records. Server-owned cluster policy remains authoritative for
acks, idempotence, retries, compression, partitioning and byte limits.

Both HTTP endpoints require `message.produce`, a writable active cluster, CSRF
available audit storage and an idempotency key. Apply creates a PostgreSQL
operation before invoking the producer. Audit intent/result events contain topic names,
record count, aggregate byte count, explicit partitions and header names only.
Keys, values and header values are never logged, audited or returned. The
Messages editor requires exact-topic confirmation and reports produced
partition/offset metadata, including per-record batch results.

`POST /api/v1/messages/produce/preview` validates the same bounded set of one
to 100 records before an idempotency key is created. Optional key/value Schema
Registry subject and version selections encode JSON input as Confluent-wire
Avro, JSON Schema or the first top-level Protobuf message, resolving at most 32
schema references. Preview validates the payload against the compiled Avro,
JSON Schema or Protobuf definition (including resolved references), rather than
checking JSON syntax alone. The response returns the prepared Base64 bytes only to the
requesting browser with `Cache-Control: no-store`; it creates no Kafka or audit
mutation. Any field change invalidates the preview. The browser also supports
local named templates, independent partition/timestamp inputs for a single
record and Text/JSON/Base64 input modes. Actual produce still uses the existing
capability, readonly, CSRF, audit, durable-operation and idempotency checks.

## Consumer Group Fleet Lag

`ListConsumerGroups` enriches only the current server-paged group rows with
committed-offset count and total lag. Core uses Sarama's batch OffsetFetch API
for at most 100 unique groups per call and falls back to bounded single-group
reads only when the broker reports that the batch protocol version is
unsupported. Pages larger than 100 are split into sequential bounded chunks.

HTTP and gRPC return `lag_available`, `offset_count` and `total_lag` on each
group. A missing batch result, negative lag or any partition error sets
`lag_available=false`; clients must not display the partial sum as zero or as
authoritative. If the whole lag fetch fails, the group inventory remains
successful and a sanitized `lag_error` explains the degraded metric. Global
lag sorting is intentionally unavailable because only the current page is
enriched.

Destructive record deletion uses
`POST /api/v1/messages/delete-records/preview` followed by
`POST /api/v1/messages/delete-records/apply`. Preview reports current oldest,
requested retained boundary and log-end offsets for every selected partition.
It returns a five-minute HMAC token bound to the authenticated principal,
session-selected cluster, topic and those boundaries. Apply accepts only that
token plus exact topic confirmation; changing the active cluster, principal,
request or token invalidates it. Core reads broker boundaries again immediately
before submitting `DeleteRecords`. Preview/apply intent and results are audited
without record payloads.

## Topic Mutation API

Typed `TopicService` contracts are bridged through `POST /api/v1/topics`,
`DELETE /api/v1/topics/{name}`, `POST /api/v1/topics/{name}/partitions` and
`PATCH /api/v1/topics/{name}/configs`. Create, partition increase and
incremental config set/delete support Kafka `validate_only` preview. Delete
requires `confirm_topic` to exactly match the path target.

Each handler evaluates its exact topic against the corresponding capability
scope and writable-cluster policy before Kafka. CSRF and available audit storage
are mandatory. Intent/result audit stores partition/replication counts and
configuration names only, never configuration values. The Topics editor
invalidates preview after any input change and gates buttons with the broker
feature snapshot while retaining server-side feature enforcement.

## ACL Mutation API

`ACLService` typed contracts are bridged by `POST /api/v1/acls`,
`POST /api/v1/acls/delete-preview` and `DELETE /api/v1/acls`. Create accepts
between 1 and 100 exact unique bindings and returns a typed target for each.
Delete preview uses all seven ACL fields as an exact Sarama filter and returns
every matching binding, not only a count.

Delete apply requires the five-minute principal/cluster-bound preview token and
the exact phrase `DELETE N ACLS`. The server repeats validate-only immediately
before apply and returns conflict if the match set changed. Sarama still performs
preview and delete as separate non-transactional broker calls, so an ACL change
in the final race window cannot be eliminated; it remains an explicit operational limitation. ACL mutations require `acl.create` or `acl.delete`, writable policy,
feature support, CSRF and sanitized intent/result audit.

## Client Quota Mutation API

`QuotaService.AlterClientQuota` and `PATCH /api/v1/quotas` use typed entity
components rather than legacy combined strings or `<default>` sentinel names.
Each component has `type=user|client-id|ip`, `match=exact|default` and a name
only for exact matches. A valid entity is one component or the user/client-id
pair. The same components are returned by quota reads for exact Edit/Delete.

Set and remove operations support Kafka validate-only preview. The WebUI
invalidates previews after changes and requires the exact derived entity label.
Server handlers enforce `quota.update` or `quota.delete`, writable policy, broker feature support,
CSRF and intent/result audit before applying the typed Core request.

## SCRAM Credential Mutation API

`SCRAMService` and `POST/DELETE /api/v1/scram` expose SCRAM-SHA-256/512 upsert
and selected-mechanism deletion. Upsert accepts standard-base64 password bytes;
password material is copied only across the immediate transport/Core call and
cleared afterward. It is never persisted, echoed, logged or audited. Audit and
typed responses contain user, mechanism and iterations only.

Delete requires exact `user:mechanism` confirmation. Both operations enforce
`scram.update` or `scram.delete`, writable policy, broker feature support, CSRF and mandatory
intent/result audit. The WebUI never displays a saved password and clears its
password input after every submission attempt.

`ApiVersions` is not sufficient for SCRAM capability detection: some Kafka
broker/controller combinations advertise API 51 and still reject the request
at runtime. The cached feature snapshot therefore performs a bounded
metadata-only `ListSCRAMCredentials` probe. Only a typed
`unsupported_by_cluster` result disables `scram.alter`; authorization and
transient failures remain visible as their actual errors. When disabled, the
WebUI shows the feature reason and does not submit a mutation.

## Broker Configuration Mutations

Broker configuration uses separate typed gRPC preview/apply contracts. Preview
always calls Kafka with validate-only. Apply requires an idempotency key and
creates a PostgreSQL operation before the Sarama call. The HTTP PATCH bridge
returns both the durable `operation_id` and typed per-broker results, so the
existing editor can show immediate partial failures while the Operations view
retains the lifecycle independently of the browser request.

The durable target stores broker IDs and sorted set/delete key names only.
Configuration values, including values for sensitive-looking keys, are never
written to operation JSON or audit events. A duplicate principal/cluster/
operation/idempotency tuple returns the existing operation without calling
Kafka again. Reusing that tuple with a different sanitized target is rejected
as a conflict rather than replaying or hiding a different request. Because
values are deliberately not persisted, a server restart
while the call is running transitions the operation to `outcome_unknown` and
never retries it automatically. Operators must inspect the effective broker
configuration before deciding whether to submit a new operation.

## Topic Mutations

Topic create, delete, partition increase and incremental config apply use the
same PostgreSQL operation and idempotency boundary. Their gRPC contracts split
validate-only preview from durable apply; HTTP apply returns `operation_id`
alongside the typed per-topic result. The WebUI creates one key after a valid
preview and reuses it for retries of that unchanged request. Delete creates a
key when its exact-topic confirmation dialog opens.

Operation targets include topic name, requested partition/replication values
and sorted config-key names. Config values are excluded. A restart while a
non-repeatable topic call is running is recorded as `outcome_unknown` and is
never retried automatically.

## Client Quota Mutations

Quota validate-only preview and durable apply are separate gRPC operations.
Apply requires an idempotency key; HTTP returns the operation ID with the typed
entity result and WebUI reuses one key for the unchanged preview. The durable
target stores canonical typed entity components, config key, numeric value and
remove flag. Quota values are operational limits, not credentials.

On restart or an uncertain timeout, reconciliation calls `ListClientQuotas`.
An exact value match or confirmed absence after remove completes the operation;
the mutation itself is never retried blindly.

## ACL Mutations

ACL create batches and confirmed delete apply require idempotency keys and
create PostgreSQL operations before calling Kafka. Delete preview signs the
complete exact match set. Both HTTP and gRPC repeat validate-only lookup and
reject a changed set before creating the durable operation. The stored delete
target contains the filter and exact bindings shown to the operator.

Reconciliation lists ACLs and completes create only when every requested
binding exists, or delete only when every signed binding is absent. It never
repeats Sarama's non-transactional filter delete after an uncertain outcome.

## SCRAM Mutations

SCRAM upsert and delete return durable operation IDs and require idempotency
keys. Password bytes are copied only into the immediate Core call and cleared
after it returns. Durable target/result JSON, HTTP responses and audit contain
only user, mechanism and iterations. No password or password-derived verifier
is persisted.

Because the persisted target deliberately cannot distinguish two passwords for
the same metadata, clients must use a new key whenever password input changes.
WebUI enforces this and reuses a key only for retrying an unchanged form.
Reconciliation can prove mechanism/iteration metadata or absence after delete,
but never claims to verify the password and never retries upsert automatically.

## Delete Records

Delete-records preview remains signed and bound to principal, selected cluster,
topic and per-partition boundaries. Apply additionally requires an idempotency
key and returns a PostgreSQL operation ID. Core re-reads oldest/log-end offsets
immediately before the Sarama mutation.

The durable target contains only topic, partition and before offset. Recovery
uses the same preview-only offset lookup and completes when every current oldest
offset has reached or passed its requested boundary. DeleteRecords is never
called again during reconciliation.

## Message Produce

Single and bounded-batch produce require idempotency keys and create durable
operations before invoking the producer. Immediate HTTP responses retain typed
partition/offset results. gRPC returns the durable operation ID; progress and
terminal state are read from Operations.

Persistent targets deliberately contain only topic, requested partition mode,
timestamp, key/value/header byte counts and header names. Message keys, values
and header values are never stored. Consequently two payloads with identical
metadata cannot be compared server-side. WebUI rotates the key whenever input
changes and reuses it only for an unchanged retry. A running call interrupted
by restart becomes `outcome_unknown`; produce is never retried automatically.

## Partition Reassignment And Durable Operations

Typed `ReassignmentService` contracts define preview, start, cancel, operation
list and progress streaming. The browser bridge uses
`POST /api/v1/reassignments/preview`, `/start`, `/cancel`,
`GET /api/v1/operations` and `/api/v1/watch/operations`. Preview tokens expire
after five minutes and bind the trusted principal, session-selected cluster and
server-derived plan. Start and cancel require an `Idempotency-Key`; cancel also
requires `CANCEL topic:partition[,partition]` exactly.

The Core derives current replicas and valid broker IDs from Kafka. The durable
manager repeats that derivation immediately before alter, rejects stale
previews, creates the PostgreSQL operation record before Sarama and never
blindly retries an uncertain admin call. Reconciliation observes active
reassignments and final topic metadata after process or browser-session loss.
Operations list/SSE are scoped to the authenticated principal and selected
cluster. Stored target/result JSON contains replica IDs and typed result codes,
never Kafka credentials, certificates or message payloads.

Preferred leader election uses the same durable lifecycle through
`ElectPreferredLeaders` and `POST /api/v1/leadership/preferred`. It requires
`broker.elect_leader`, a writable cluster, broker feature support, an
`Idempotency-Key` and exact `ELECT topic:partition[,partition]` confirmation.
Reconciliation reads topic metadata and succeeds only when every selected
partition leader equals its first (preferred) replica. Unclean election is not
an alias or option on this endpoint and remains default-denied and unimplemented.

## Finalized Cluster Features

`MetadataService.GetClusterFeatureLevels` and `GET /api/v1/cluster-features`
expose the intersection of broker-supported feature ranges plus the cluster
finalized epoch/min/max levels. Kafka Menu obtains this from broker
`ApiVersionsResponse v3`; Sarama has no separate public `DescribeFeatures`.

`ClusterFeatureService` and HTTP `/cluster-features/preview` and `/apply`
provide the dangerous write path. Preview validates every target against every
broker. Apply requires `cluster.update_features`, writable policy, CSRF, a
principal/cluster-bound token, exact epoch/feature confirmation and an
idempotency key. Core re-reads the epoch before Sarama `UpdateFeatures`, and
durable reconciliation observes finalized levels after timeout or restart. See
`docs/operations/cluster-feature-recovery.md`.

## Current Root Session API

Local root access is separate from OIDC and exists for bootstrap and break-glass
administration.

- `GET /api/v1/root/session`: returns whether local root login is configured and
  whether the current request has an authenticated local root session.
- `POST /api/v1/root/session`: accepts a JSON password, verifies it against the
  configured root verifier, creates a server-side root session and sets an
  `HttpOnly` SameSite cookie. The request still requires the browser CSRF token
  issued by a previous safe API call.
- `DELETE /api/v1/root/session`: clears the root cookie and removes the
  server-side session marker. The request requires the browser CSRF token.

Root credentials have no built-in default. Configure one explicit source:
`ROOT_PASSWORD_BCRYPT_HASH`, `ROOT_PASSWORD_HASH`, `ROOT_PASSWORD_FILE` or
`ROOT_PASSWORD`. Raw passwords are used only as bootstrap secret input and are
converted to an in-memory bcrypt verifier at startup. Login audit events never
store the submitted password.

`AUTH_MODE` is mandatory at runtime. `required` fails startup unless root or OIDC
and PostgreSQL audit storage are configured; `development` explicitly enables
the local development principal.
Root login is limited to five attempts per client address per minute before
bcrypt and is also protected by a global request budget.

Production deployments should use `ROOT_PASSWORD_BCRYPT_FILE`. The file stores
only a bcrypt verifier, is mounted from a private persistent volume and enables
`PUT /api/v1/root/session`. Rotation requires an authenticated local-root
session and the current password, rejects passwords shorter than 12 characters,
atomically replaces the verifier file with mode `0600`, invalidates every root
session and clears the caller cookie. Success and failure audit events contain
only the operation outcome; raw passwords and bcrypt hashes are never included.

When the root verifier is available, common API middleware requires a valid
server-side root session for every `/api/v1` endpoint except the root session
endpoint itself. The resolved `local-root/root` principal is attached to request
context before handlers run. Only `AUTH_MODE=development` permits the
`local/local-admin` fallback. OIDC sessions populate
the same request-context principal boundary.

## OIDC Browser API

- `GET /auth/oidc/login`: creates one-time state, nonce and PKCE verifier, sets a
  signed HttpOnly flow cookie and redirects to Keycloak.
- `GET /auth/oidc/callback`: validates the flow cookie/state, exchanges the code,
  verifies the ID token, registers the principal and sets the HttpOnly OIDC
  session cookie.
- `GET /api/v1/oidc/session`: returns provider availability, authenticated
  principal and local assignment state without exposing tokens.
- `DELETE /api/v1/oidc/session`: deletes the local session and returns the
  Keycloak logout URL; CSRF validation is required.

OIDC configuration uses `OIDC_ENABLED`, `KEYCLOAK_ISSUER_URL` for internal
discovery, `KEYCLOAK_PUBLIC_URL` for the expected public issuer and browser
endpoints, `KEYCLOAK_CLIENT_ID`, `OIDC_SESSION_SECRET` and `OIDC_SESSION_TTL`.
`OIDC_SESSION_SECRET` must contain at least 32 random bytes.
OIDC always requests the email scope. A verified email is required for login
and is the unique human-facing user identity; immutable issuer and subject stay
as hidden authorization keys.
OIDC principal source is namespaced with the validated public issuer before
local group lookup. Login-flow/session maps are bounded and expired entries are
removed before admitting new records.

## Audit API

Audit events use a PostgreSQL-only structured schema. HTTP watcher rows and gRPC
`AuditEvent` responses expose principal source/id/username, optional email,
non-bearer audit session ID, request ID, trusted remote address, effective local
group, capability and decision code/reason. Raw cookies, OIDC tokens, Kafka
credentials, secret references and Kafka message payloads are excluded.

Common route capability denials are recorded as `authorization.denied`; an OIDC
principal without a local assignment is recorded as
`authorization.assignment_required`. OIDC and local-root login/logout events use
the same structured identity fields.

Successful cluster and access-group mutations use PostgreSQL transaction methods
that write the mutation and audit event atomically. Audit decisions are captured
before state changes.

## Service Groups

Planned gRPC services:

- `ClusterService`: cluster list, details, save/delete, test connection.
- `MetadataService`: overview, brokers, diagnostics, topics, topic details.
- `ConsumerGroupService`: groups, offsets and lag; durable offset reset
  preview/apply, selected committed-offset deletion, inactive-group deletion
  and selected static-member removal. Browser mutations require target-derived
  confirmation, idempotency, capability/resource scope, readonly and feature
  checks; offset reset previews are short-lived and principal/cluster-bound.
- Cluster feature snapshots combine every broker's API versions with the
  operator's required Kafka compatibility version. Each feature exposes its
  minimum Kafka release and configured ceiling; an explicit older ceiling
  produces `unsupported_by_cluster` before a mutation client is opened.
- Leadership has separate preferred and unclean operations. Unclean election
  is default-deny even for built-in root/admin groups, accepts only leaderless
  partitions, requires an explicit custom-group grant and the exact
  `I ACCEPT DATA LOSS UNCLEAN ELECT ...` confirmation, and is tracked as a
  durable operation until Kafka reports leaders for every selected partition.
- High-cardinality list responses use bounded pages and opaque cursors even
  when Sarama must fetch a complete broker-side result. Consumer Groups accepts
  `page_size`, `page_token`, `filter`, allowlisted `sort` and
  `order=asc|desc`; WebUI previous/next navigation retains server cursors.
  Topics, ACLs, client quotas and SCRAM credential metadata use the same
  contract with resource-specific sort allowlists and a maximum page size of
  500.
  Active reassignments and committed offsets follow the same model. Durable
  Operations use an opaque PostgreSQL keyset cursor over update time and ID;
  tokens are bound to sort direction while principal and cluster constraints
  are always reapplied server-side.
  Audit history is served separately from its live SSE tail by
  `GET /api/v1/audit`. Its descending keyset cursor is bound to free text,
  principal, cluster, operation, success/failure and RFC3339 time-range filters,
  so a token cannot be reused with a different audit query. The Audit screen
  exposes these structured filters through its `Audit filters` dialog while
  the shared search field remains the free-text filter.
  Schema Registry subjects and ksqlDB metadata objects use the same bounded
  cursor contract; their WebUI screens send filters and sorting to the server
  instead of slicing a broker/platform response locally.
- `MessageService`: bounded message reads and audited produce.
- `AclService`: ACL list/create/edit/delete/import/export.
- `QuotaService`: quota list and audited alter.
- `ScramService`: SCRAM metadata and deferred credential mutation.
- `ReassignmentService`: active reassignments, preview/apply/cancel.
- `SchemaRegistryService`: subjects, schemas, compatibility and audited writes.
- `KSQLService`: server info, metadata, pull query and audited terminate.
- `AuditService`: audit list, filters and export.
- `WatchService`: streaming snapshots for heavy table refresh and post-write
  invalidation.

## Load Rules

- Every list API accepts page size, page token, filter, sort and field mask.
- Every long operation accepts context cancellation and request timeout.
- HTTP list endpoints accept an allowlisted comma-separated `fields` mask and
  `timeout_ms` from 100 through 120000. Field masks are applied to each row,
  become part of the opaque cursor identity, and invalid fields fail with 400.
  The timeout creates the context deadline used by storage, Kafka, Schema
  Registry or ksqlDB rather than only limiting browser-side waiting.
- Message reads always have row and byte limits.
- Watch streams publish snapshot versions and deltas only when data changes.
- Frontend tables must virtualize rows once data can exceed a few hundred rows.
- API responses must never include raw saved secrets.
- Schema Registry responses are bounded to 16 MiB. ksqlDB metadata responses
  are bounded to 8 MiB and pull-query responses to 32 MiB before JSON decode.
  Oversized upstream responses fail without allocating the complete body.
- ksqlDB metadata read, bounded pull query, cancellable push query, DDL/DML
  execute and terminate query use independent permissions. Push queries close
  their upstream request on browser disconnect, Stop, timeout or row/byte limit.
  DDL/DML audit stores only statement class, verb and affected object names;
  full SQL and query results are excluded by default.
- Browser ksqlDB execution history is session-local, cluster-scoped and opt-in.
  It is disabled by default and is not a server audit source.
- Platform endpoints are normalized records keyed by cluster and kind. A
  principal session selects Schema Registry, ksqlDB and Kafka Connect endpoints
  independently; endpoint URLs and credential references are omitted from list
  responses. Per-endpoint timeout and row/byte ceilings constrain ksqlDB work,
  while bounded info probes persist independent online/offline health.
- Endpoint create/update/delete is cluster-scoped and audited atomically with
  its local Basic or Bearer credential lifecycle. Existing credentials are
  preserved unless a request explicitly replaces or clears them. URLs,
  usernames, passwords, bearer tokens and credential references are never
  returned to the browser or copied into audit payloads.
- Schema Registry and ksqlDB URLs must not contain URL userinfo. API, gRPC and
  export mappings strip userinfo defensively from any pre-existing database
  value; platform authentication uses separate write-only secret references.
- Audit payloads must never include message values, Kafka credentials or token
  values.

## Boundary Rules

- `internal/kafka`, `internal/storage`, `internal/access`, `internal/audit`,
  `internal/schemaregistry` and `internal/ksqldb` stay UI-independent.
- `internal/httpapi` maps API requests to core services and DTOs.
- `web/` contains presentation only.
- Authentication identity is attached to request context before handlers call
  core services.
- Write paths always check app capability and cluster readonly state before
  Kafka calls.
