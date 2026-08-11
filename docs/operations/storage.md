# PostgreSQL Storage

Kafka Menu supports PostgreSQL as its only application database. The server
opens `DATABASE_URL` through `storage.OpenDatabaseURL`, applies embedded
PostgreSQL migrations and exposes the opened handle to `/readyz`. Kafka, Schema
Registry and ksqlDB readiness stays opt-in through `READINESS_REQUIRE_*`; it
uses the configured/default readiness cluster and never a user's session
selection.

Audited cluster deletion terminalizes every recoverable durable operation for
that cluster as `cancelled` in the same PostgreSQL transaction. Reconciliation
also marks an operation `failed` when its referenced cluster no longer exists,
so orphan records cannot remain in or starve the recoverable queue.

SQLite is not a runtime, development or migration target. `sqlite:` URLs are
rejected, the SQLite driver is not linked, and no SQLite migration set is
embedded.

## Runtime Contract

- Package: `internal/storage`
- Driver: `github.com/jackc/pgx/v5/stdlib` (`pgx`)
- URL schemes: `postgres://` and `postgresql://`
- Migrations: `internal/storage/migrations/postgres/*.sql`
- Migration history: `schema_migrations`
- Local version: PostgreSQL 18 from `docker/docker-service.yml`

The current schema is a fresh PostgreSQL baseline. Legacy SQLite databases and
legacy audit columns are intentionally not migrated. Existing local Docker
volumes must be recreated when adopting this baseline.

## Schema

- `clusters`: Kafka endpoints and non-secret cluster settings.
- `kafka_secrets`: secret material referenced from clusters by `secret_ref`.
- `audit_events`: structured principal, request/session correlation, capability
  decision and sanitized operation result.
- `app_settings`: runtime key/value settings.
- `saved_filters`: saved UI filters.
- `app_groups`: locally managed custom groups and capability grants.
- `app_user_group_assignments`: many-to-many local application group membership
  keyed by principal source, principal ID and group ID. User management replaces
  the complete assignment set atomically; Keycloak roles and groups are not
  authorization inputs.
- `identity_principals`: validated OIDC subjects seen by Kafka Menu. Tokens and
  Keycloak authorization data are never stored. Principal source contains the
  validated issuer namespace; timestamps use PostgreSQL `TIMESTAMPTZ`.
- `session_cluster_selections`: one server-derived session selection with its
  local principal source/id; no browser-controlled session key is accepted.
  Logout clears it synchronously. Root/OIDC session managers expose only an
  expired audit-session reference to a periodic cleaner, which retries failed
  PostgreSQL cleanup without retaining cookies, bearer tokens or OIDC tokens.
- `cluster_user_assignments`: local principal availability assignments for
  shared cluster workspace objects. Keycloak remains identity-only.
- `cluster_broker_topology`: durable broker diagnostic read model. HTTP reads
  this table only; the independent broker monitor updates status, response time,
  connection error and check time separately for each broker row. Migration
  026 adds persisted replica count, replica bytes, log-directory capacity and
  metric check time. Migration 051 adds leader and preferred-leader counts with
  an independent snapshot timestamp. The monitor stores each broker's metric result separately,
  and authoritative topology UPSERTs preserve both health and metric columns.
- `cluster_capability_snapshots`: bounded, expiring non-secret `ApiVersions`
  profiles for every discovered broker, their common safe API ranges,
  configured-version compatibility result and probe timestamps. Connection,
  security, Kafka-version and active certificate changes invalidate the row.
  A partial/transient probe retains the previous known-good row and marks it
  stale instead of replacing it with an incomplete profile.

`clusters.kafka_version` is the operator-supplied Kafka compatibility version
and is required for every new or updated connection. Migration 023 adds a
`NOT VALID` constraint: it rejects new empty/`auto`/`default` values without
preventing startup when an older row still contains one. Legacy invalid rows
remain listable for repair but are excluded from session fallback and rejected
before Kafka tests, material replacement preflight, readiness, durable
reconciliation or typed operator-service resolution.

Builtin groups `root`, `admin`, `user` and `guest` remain code-defined under
`internal/access`.

## Audit Identity

Audit rows contain dedicated fields for:

- principal source, immutable ID and preferred username;
- optional email when `AUDIT_INCLUDE_OIDC_EMAIL=true`;
- non-bearer audit session ID;
- request ID and trusted client address;
- effective local group;
- capability, decision code and reason;
- cluster, operation, target, sanitized request details and result.

Raw session cookies, OIDC tokens, Kafka credentials and message payloads must
never be written to audit storage.

## Repository Tests

Repository tests require a dedicated disposable PostgreSQL database:

```powershell
$env:POSTGRES_TEST_DATABASE_URL="postgres://kafkamenu:kafkamenu@localhost:15432/kafkamenu_test?sslmode=disable"
go test ./internal/storage
```

The tests truncate repository tables. Never use an application or production
database in `POSTGRES_TEST_DATABASE_URL`.

GitLab CI provides PostgreSQL 18, sets `POSTGRES_TESTS_REQUIRED=true` and runs
the full `go test ./...` suite. In CI, a missing `POSTGRES_TEST_DATABASE_URL` is
a hard failure rather than a skipped repository suite.

Access-group, assignment, cluster upsert/delete and cluster import success events
are inserted atomically with their mutations by `internal/storage`.

## Backup And Restore

Use PostgreSQL-native logical, physical or managed PITR backups. Include
`schema_migrations` and protect backups as sensitive because `kafka_secrets` may
contain credentials. Cluster export/import is not a database backup and omits
secret references and secret values by design.

External Kubernetes or External Secrets sources must be backed up separately;
the PostgreSQL backup alone cannot restore externally stored Kafka credentials.

The current plaintext PostgreSQL secret table is accepted for the current
production scope and is not a delivery blocker. Database access, dumps and
backups are therefore secret-bearing assets. Application-level encryption and a
managed mounted-volume backend remain deferred hardening described in
`docs/security/secrets.md`.
