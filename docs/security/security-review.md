# Release security review

Date: 2026-07-17. Scope: RBAC, principal/session isolation, watcher/cache,
SQL and regex inputs, message masking, platform clients, CSRF, SSRF boundaries,
audit and secret handling.

## Result

No new critical or high-severity issue was found. One test-hygiene defect was
fixed: two PostgreSQL access-group tests relied on role IDs that were no longer
created after the role-binding foreign-key validation was tightened. The tests
now create their explicit custom role prerequisites and the complete storage
integration package passes.

## Evidence reviewed

- Capability-to-permission mapping, deny-by-default behavior, readonly/write
  policy and regex-scoped role bindings are shared by route and mutation checks.
- Keycloak remains identity-only. OIDC requires a normalized email by default;
  local authorization and cluster assignment remain in PostgreSQL.
- Session cluster selection and platform endpoint selection are principal-bound.
  Watcher invalidation targets the matching session/principal/cluster only.
- Unsafe HTTP requests require the CSRF cookie/header pair. Preview tokens are
  signed, bounded to operation context and principal where applicable, and
  mutations do not receive automatic blind retries.
- SQL values use driver parameters. Dynamic SQL fragments are closed enums,
  generated placeholders or validated sort directions; user strings are not
  concatenated as executable SQL.
- Access scope and masking regexes are validated and bounded. Message masking
  fails closed, filtering sees only the masked representation, and explicit
  unmasking is audited without payload bytes.
- Schema Registry, ksqlDB and Kafka Connect accept only absolute HTTP(S) URLs
  without URL credentials. Endpoint credentials are write-only and list/export/
  audit responses expose metadata only.
- Kafka passwords, SCRAM passwords, OAuth client secrets, certificates,
  Kerberos material, SQL text and message payloads are excluded from audit and
  operator diagnostics. Plugin ZIP extraction validates archive paths, size and
  JAR presence before staging.
- The browser session cache stores compact non-payload signatures only. Metric
  categories are allow-listed and omit object IDs, principals, URLs after the
  resource segment, queries and payloads.

The focused command completed for `internal/access`, `internal/identity`,
`internal/httpapi`, `internal/schemaregistry`, `internal/ksqldb`,
`internal/kafkaconnect` and `internal/secrets`. After the test prerequisite fix,
`internal/storage` completed separately against `kafkamenu_test`.

## Accepted and deployment-controlled risks

1. PostgreSQL platform/Kafka secrets remain plaintext at rest as an explicitly
   accepted interim risk. Database access, backups and logs must be treated as
   sensitive; application responses remain redacted.
2. Operators with platform-endpoint management permission can intentionally
   configure internal HTTP(S) services reachable from the Kafka Menu process.
   This is required for private Schema Registry, ksqlDB and Connect deployments.
   URL credentials are rejected, every mutation is capability-checked/audited,
   and production egress/network policy must restrict destinations. Arbitrary
   request URLs are never accepted from normal read/query endpoints.
3. PostgreSQL audit is operational history rather than a tamper-proof external
   trail. Environments requiring non-repudiation need centralized append-only
   delivery.
4. Browser diagnostics are session-local support data, not a centralized
   observability backend. Infrastructure metrics should provide replica-wide
   alerting without adding user or payload labels.

These risks are not release regressions and are already constrained by the
documented security and deployment boundaries.
