# Web Migration Status

Kafka Menu is now treated as a web application project. The active runtime is a
Go server with an embedded TypeScript/Vite web UI, Docker-first local testing
and Kubernetes deployment behind Traefik.

The old Fyne/desktop plan is not required for new work. Any still-useful desktop
behavior notes belong in the relevant document under `docs/` before they are
used for implementation.

## Current Direction

- Backend: Go server in `cmd/kafkamenu-server`.
- Core services: Kafka, storage, access, Schema Registry and ksqlDB packages stay
  independent from presentation code.
- Frontend: lightweight TypeScript SPA in `web/src`, built into
  `web/assets/static`.
- Local runtime: `docker/docker-service.yml` on Docker Swarm with Kafka, PostgreSQL 18,
  Keycloak, Schema Registry, ksqlDB and the app.
- Target deployment: the production Kafka Menu Helm chart under
  `kubernetes/kafkamenu`, routed by Traefik. PostgreSQL, Kafka and Keycloak are
  external dependencies.

## Access Model

OIDC login and local principal-assignment integration are implemented. Browser
session and CSRF boundaries are in place. The current model has builtin
application groups `root`, `admin`, `user` and `guest`, custom groups, scoped
capability grants and a local root session path. Keycloak authenticates users but
does not manage Kafka Menu groups or capabilities.

The UI offers independent Keycloak and local-root login actions. A validated
Keycloak user without a Kafka Menu assignment sees assignment-required state and
no Kafka data. Root/admin uses the Groups screen to assign exactly one
admin/user/guest/custom group to each known OIDC principal.

Root is a local-only system group with admin capabilities. It is independent from
OIDC and exists for bootstrap and break-glass access. Kafka ACLs and cluster
readonly checks remain lower enforcement boundaries.

The Audit screen shows structured identity and authorization context: principal,
effective group, capability decision, request ID, non-bearer audit session ID
and trusted remote address. OIDC email is omitted unless
`AUDIT_INCLUDE_OIDC_EMAIL=true`.

When local root authentication is configured, the frontend checks session status
before loading bootstrap or Kafka metadata and opens the root login dialog when
authentication is required. The server remains authoritative and returns a JSON
401 envelope for protected API calls without a valid session.

## UI Baseline

The cluster screen now includes a Fyne-like settings editor, connection test,
secret-free JSON import/export and confirmed deletion. Management controls are
shown only when the current effective access grants the matching granular cluster capability; local-root
deployments additionally require an active root session.

The first web UI intentionally keeps the old operator layout shape: left
navigation, top context and action bar, dense resource table, details pane and
bottom status line. Future UI refinement should continue from the web source
files, not from desktop code.

The details pane is information-only in the Users workspace. On screens wider
than 1920 px it can be collapsed, with the preference restored from browser
local storage after reload; narrower layouts keep the modal drawer behavior and
do not reserve an empty details column when the drawer is closed. The compact
single-column layout is the default; the fixed details column is enabled only
inside the wide-screen media query so viewport resizing cannot leave a phantom
empty column.

Dangerous actions must use the shared confirmation pattern and still require
server-side capability, readonly and audit checks before any Kafka write call.
Unsafe browser API requests also require the signed CSRF token header generated
from the server-issued CSRF cookie.
