# Security

Kafka Menu is moving to a web deployment model: Go server, browser UI, Docker
local testing, later Kubernetes behind Traefik. Keycloak is part of the target
infrastructure. Browser session, CSRF, OIDC login and local principal assignment
are implemented.

## Enforcement Boundary

Kafka credentials and Kafka ACLs remain the real Kafka enforcement layer. Kafka
Menu adds application guardrails for operator safety, but it is not a replacement
for broker ACLs, network policy, TLS, SASL or organizational access controls.

Write operations must pass:

- server-side capability checks;
- the saved cluster `readonly` flag;
- operation-specific validation;
- CSRF validation for unsafe browser bridge requests;
- confirmation UX;
- audit event creation.

OIDC write operations include the authenticated Keycloak principal in the
server-side decision and current audit identity.

## Identity

Keycloak/OIDC authenticates browser users. Local bootstrap and break-glass access
uses the separate root session API. Runtime startup requires explicit
`AUTH_MODE=required|development`. Deployed Docker and Kubernetes configurations
use `required` and startup fails unless root credentials or OIDC are available.
`required` also requires PostgreSQL for durable application audit. Only explicit
`development` mode may use `local/local-admin`. Root is a local-only system
identity with admin capabilities, not a Keycloak/OIDC group or role.

Authenticated principals are attached to request context before handlers,
capability evaluation and audit construction run.

The local Docker Keycloak realm contains no Kafka Menu authorization roles or
groups. Keycloak only authenticates identities; Kafka Menu storage owns each
principal-to-group assignment and all capability decisions. Keycloak must never
define or map the Kafka Menu local `root` group. Bundled Keycloak users and
passwords are local test fixtures and must not be reused in a deployed
environment.

OIDC uses Authorization Code flow with PKCE S256, random state and nonce, and a
short-lived signed HttpOnly flow cookie bound to the initiating browser. The
server validates ID-token signature, issuer, client audience and expiry. Raw ID,
access and refresh tokens are discarded after callback validation. The
server-side session stores principal `sub`, verified email, display username and its own bounded
expiry from `OIDC_SESSION_TTL`; it does not reuse the ID token for API
authorization. The `email` scope is mandatory. Login is rejected when the ID
token has no email or `email_verified` is not true. PostgreSQL enforces unique
OIDC emails case-insensitively.

Audit correlation uses a separate random session identifier, not the bearer
session ID or signed cookie value. Audit events also include request ID, trusted
client address, effective local group and capability decision code/reason.

An authenticated OIDC principal is registered locally by validated issuer and
immutable `sub`. The issuer is encoded into the persisted principal source, so
subjects from different realms cannot share assignments. Until root/admin
assigns one non-root Kafka Menu group, all protected APIs
return `assignment_required`. Route capability checks run before handlers and
Kafka ACL remains the final broker-side enforcement boundary.

WebUI uses email as the user-facing identity and does not expose encoded issuer
or subject values in ordinary user and cluster-assignment controls. The stable
issuer plus `sub` key remains internal so changing an email in Keycloak cannot
silently transfer local permissions. Deleting a user removes the local identity,
role sets and cluster assignments in one audited transaction; it never deletes
the upstream Keycloak account.
The per-workflow service-principal matrix and least-privilege provisioning
guidance are maintained in [`kafka-permissions.md`](kafka-permissions.md).

Root login permits five attempts per client address per minute and also uses a
global budget before bcrypt. OIDC login initiation has separate per-client and
global budgets. OIDC flows/sessions and root sessions have fixed in-memory
capacities with expiry cleanup; rate-limited requests return HTTP 429.

Root password rotation uses a server-controlled `ROOT_PASSWORD_BCRYPT_FILE`.
Only the bcrypt verifier is persisted. Successful rotation invalidates all root
sessions, including the initiating session, and requires a fresh login. Audit
records contain the result but never raw passwords or verifier hashes.

Browser OIDC access/refresh tokens are never stored. Kafka OAUTHBEARER uses a
separate documented client-credentials lifecycle: its write-only client secret
is stored in the sensitive PostgreSQL Kafka credential row under the accepted
interim plaintext-secret risk, while issued access/refresh tokens remain only
in the reusable in-memory token source. They are never returned, exported,
logged, audited or persisted.

Structured request logs are metadata-only: request ID, method, normalized path,
status, response size, duration and trusted network metadata. Query strings,
request/response bodies, message keys/values, Authorization and Cookie headers,
Kafka credentials and managed material bytes are excluded. Background logs use
cluster and broker identifiers plus sanitized operation errors; they never log
cluster configuration or secret records.

Application capabilities decide whether Kafka Menu attempts an operation. Kafka
ACL and Kafka credentials still decide whether Kafka accepts it.

## Storage

The desktop local-executable storage model has been removed from the active
build. Server storage is configured through runtime environment and Docker/
Kubernetes configuration.

PostgreSQL is the only supported application database. SQLite support and legacy
audit columns are intentionally absent. The audit schema stores structured
principal, request/session correlation, effective group and capability decision
fields.

Cluster and access-control mutations write their success audit event in the same
PostgreSQL transaction. Authorization identity, group and decision are captured
before the mutation so self-demotion cannot rewrite the audit reason.

## Secret Handling

Kafka Menu must not:

- display saved secrets back to the user;
- write raw secrets to logs;
- write raw secrets to audit payloads;
- include raw secrets in exported settings;
- store message key/value/header values in audit events.

Current production-scope decision:

- the existing plaintext PostgreSQL secret table is accepted as an interim risk
  and does not block the current build;
- database access, dumps and backups must be treated as secret-bearing assets;
- saved values remain excluded from browser responses, logs, audit and exports.

Deferred hardening options:

- encrypted PostgreSQL payloads, with the encryption key supplied outside the
  database;
- managed files below one configured directory on a container-mounted volume,
  written atomically with directory/file permissions `0700`/`0600`;
- Kubernetes Secret, CSI and External Secrets may populate that mounted volume.

Browser/API input selects logical secret references, never arbitrary host or
container paths. See `docs/security/secrets.md` for the backend contract.

## Application Logging

Server logs are intended for diagnostics and must not include raw Kafka
credentials, Keycloak token values or Kafka message payloads.

## Browser CSRF

Unsafe API methods require a signed double-submit CSRF token. Safe API responses
set the `kafkamenu_csrf` cookie, and the web client sends the same value in the
`X-KafkaMenu-CSRF` header for unsafe requests. The CSRF token is a browser
request guard, not an authorization decision; capability checks, readonly checks
and audit still run server-side.

## Exports

Cluster exports must omit secret values. ACL exports contain Kafka ACL
definitions, not Kafka credentials.

Cluster create, update and delete require their matching capabilities; import
uses `cluster.import` and export uses `cluster.read_config`.
Capability scopes are checked for every affected cluster ID. When authentication
is configured, these operations require an authenticated local root or assigned
OIDC principal whose group grants the matching cluster capability. Cluster audit records omit
bootstrap servers, Schema Registry and ksqlDB URLs, SASL settings and secret
references.

## Readonly Clusters

The cluster `readonly` flag blocks Kafka Menu write workflows before Kafka calls.
It does not change broker ACLs and does not guarantee safety for other tools
using the same Kafka credentials.
