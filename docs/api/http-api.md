# HTTP API

## Status And Base URL

HTTP/JSON is the currently reachable application API. All application routes
use `/api/v1`; OIDC redirects use `/auth/oidc`. Health endpoints are `/healthz`
and `/readyz`.

The complete machine-readable contract is [openapi.yaml](../openapi.yaml). Route
registration in `internal/httpapi/server.go` remains the implementation source
of truth.

## Authentication

Two browser session types are supported:

- local root: `POST /api/v1/root/session` with a password, followed by an
  HttpOnly session cookie;
- Keycloak OIDC: navigate to `/auth/oidc/login`; the callback establishes an
  HttpOnly OIDC session cookie.

Keycloak authenticates identity only. Kafka Menu PostgreSQL assigns the OIDC
principal to one local group. The `root` group is local-only and cannot be
assigned to OIDC identities.

## CSRF

Safe `/api/v1` responses issue the readable `kafkamenu_csrf` cookie. Every
unsafe method must echo that exact signed value in `X-KafkaMenu-CSRF`.
Authentication cookies remain HttpOnly. Swagger requests that mutate state must
run from the same origin and include both credentials and the CSRF header.

## Active Cluster

The server resolves the active cluster from the authenticated session. It is
not sent as an arbitrary query parameter by ordinary WebUI requests. Selecting
`POST /api/v1/clusters/{id}/select` changes only that session and invalidates
its existing metadata/operation streams.

## Pagination

List APIs use some or all of:

| Parameter | Contract |
| --- | --- |
| `page_size` | 1..500 unless an endpoint documents a lower bound. |
| `page_token` | Opaque token; never parse or modify it. |
| `filter` | Case-insensitive server filter. |
| `sort` | Endpoint-specific allow-list. |
| `order` | `asc` or `desc`. |

Responses expose `total` and `next_page_token`. Changing active cluster,
filter, sort or page size invalidates the current token.

## Broker Diagnostics

`GET /api/v1/brokers` reads only the PostgreSQL broker diagnostic read model.
It does not call Kafka, wait for metadata, probe nodes, aggregate log-directory
metrics or trigger a refresh. The route therefore remains responsive while the
Kafka controller or metadata path is unavailable.

An independent process worker probes every persisted broker separately with a
bounded `ApiVersions` request. It writes each node's `connected`, response time,
sanitized connection error and check time with an individual PostgreSQL UPDATE.
The probe timeout and database-write timeout are independent; failure of one
node cannot cancel another node's update or clear the persisted topology.
After probing, the worker uses at most one bounded `DescribeLogDirs` call for
the online node set and stores each broker's replica count, replica bytes and
disk-capacity result independently. A measured broker with no replicas returns
`metrics_available=true` and `replica_count=0`. `metrics_checked_at` reports the
age of this persisted metric snapshot. Missing disk capacity does not discard
the available replica byte count.

Scheduled refresh runs every 30 seconds. A broker that does not answer within
6 seconds is persisted as `Offline`. After rendering the GET response, WebUI
sends `POST /api/v1/brokers/refresh`; this queues an additional refresh for the
active session cluster and returns `202`. Duplicate pending requests for one
cluster are coalesced, and a forced cycle resets the 30-second schedule.

The same monitor persists a five-minute cluster capability snapshot. Cluster
responses expose the configured Kafka version, compatibility result,
mixed-profile flag, observed broker count, last successful probe time, stale
state and source. Broker rows expose their individual non-secret API ranges.
`ApiVersions` is used only as a compatibility profile and never reported as an
inferred Kafka product release.
WebUI performs one delayed PostgreSQL-only reread and, only while an online
broker still has no metric snapshot, one final delayed reread. Neither reread
submits another monitor trigger or calls Kafka.

Successful explicit connection tests and Overview metadata calls update the
known topology. Their failures do not delete existing rows. Live broker storage
and configuration data remain separate bounded routes under
`/api/v1/brokers/storage` and `/api/v1/brokers/configs`.

Controller identity comes directly from the latest successful Kafka
`DescribeCluster` response and is persisted immediately. Kafka Menu does not
vote, debounce or infer it from node health. The GET route displays that stored
authoritative result; a failed metadata call leaves the prior snapshot intact.

## Errors

Non-success API responses use:

```json
{
  "error": {
    "code": "unsupported_by_cluster",
    "message": "Kafka feature is unavailable"
  }
}
```

Expected statuses include 400 validation, 401 unauthenticated, 403 capability
or CSRF denial, 404, 409 conflict/unsupported/stale preview, 413 body too large,
422 failed candidate connection and 429 throttling/queue pressure. Do not build
logic from human `message`; use stable `code`.

## Durable Mutations

Write endpoints require capability, writable cluster policy, Kafka feature
support and audit. Risky operations use preview/apply plus exact confirmation.
Apply requests require an `Idempotency-Key` header containing 8..128 safe
identifier characters. The response operation status may be
`submitted`, `succeeded`, `partial`, `failed` or `outcome_unknown`; use
`/api/v1/operations` or the operation SSE stream for final state.

Never automatically retry a mutation with a new idempotency key after timeout.
Inspect the durable operation because Kafka may already have applied it.

## SSE

These endpoints return `text/event-stream`:

- `/api/v1/watch/metadata`;
- `/api/v1/watch/audit`;
- `/api/v1/watch/operations`.

The first event is immediate. `once=true` returns one event and closes, useful
for diagnostics. Streams are cancelled when session/selection/assignment
context becomes invalid; clients must refresh bootstrap before reconnecting.

## Payload And Secret Rules

- Unsafe request body: maximum 1 MiB.
- Message reads/writes: endpoint and cluster byte/row limits.
- Schema Registry response: 16 MiB.
- ksqlDB metadata/query response: 8 MiB / 32 MiB.
- Certificate, private-key, password, OAuth secret and Kerberos bytes are
  write-only and absent from read responses, exports, audit and operation JSON.
