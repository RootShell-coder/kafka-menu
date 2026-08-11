# Users and access operator guide

Kafka Menu keeps authentication and authorization separate. Keycloak proves the
browser identity and supplies a verified email; Kafka Menu stores Role Set
assignments locally. Keycloak roles and groups are never imported. Kafka ACLs
and the cluster credentials remain the final Kafka enforcement boundary.

## Find and provision a user

Open **Users**. Search accepts email, username, provider, Role Set or role text.
Use the Role Set and cluster filters when the directory is large. **With roles**
and **Without roles** separate provisioned identities from authenticated users
that currently receive default deny.

Open a user row, search the available Role Sets in the expanded user card,
select one or more sets and choose **Save roles**. Review the access
expansion/reduction text before confirming. **Remove access** leaves the local
identity present but removes all Role Sets. Multiple selected Role Sets are
additive: any complete matching grant can allow an operation. User mutations
are deliberately individual; the directory has no bulk selection or bulk
mutation workflow.

## User lifecycle

**Suspend** preserves assignments, revokes every active Kafka Menu OIDC session
and prevents those assignments from becoming effective until activation.
**Revoke sessions** signs the user out without changing access. **Delete user**
requires the exact verified email and removes only Kafka Menu identity, Role Set
and cluster assignments. It never deletes the Keycloak account. A later valid
Keycloak login creates a fresh local identity with no old assignments.

## Roles and Role Sets

Use **Role catalog** to create resource/action permissions. Writable and
dangerous permissions are marked. Builtin roles are inspectable and immutable;
custom roles can be cloned, edited and archived. A role still referenced by a
Role Set cannot be deleted.

Use **Role sets** to combine roles with optional cluster and resource regex
patterns. Empty patterns mean all targets. Prefer anchored patterns such as
`^prod-eu$` and `^orders\.`. The editor validates expressions, shows examples
from loaded resources and warns about unrestricted `.*`. An empty Role Set is
stored with the explicit `no-roles` binding and grants nothing.

Every save first shows added/removed permissions or bindings and currently
affected users. Dangerous permissions and widened scopes require exact typed
confirmation. If another operator saves after the editor was opened, Kafka Menu
returns a concurrent-update conflict; reload, inspect the new diff and apply the
intended change again.

**Version history** shows immutable definition snapshots. Restoring a snapshot
requires an exact confirmation and copies it into a new current version. It
does not rewrite prior versions or audit events.

## Explain and verify access

User details include effective access for the active cluster. The simulator
checks one user, capability and resource without executing the operation and
shows the exact Role Set, role and binding responsible for allow or deny. The
server uses the same evaluator for previews, route guards and mutation guards;
WebUI button state is only presentation.

Common deny reasons are:

- no Role Set assignment or only `no-roles`;
- capability absent from every assigned role;
- cluster or resource regex does not match the complete target;
- cluster is read-only for an operation that requires writes;
- credentials policy does not permit writes;
- the user is suspended.

## Audit and incident checks

Explicit access mutations commit their success audit event in the same
PostgreSQL transaction. Audit rows include principal, effective Role Sets and
roles, capability decision, target and sanitized request details. They never
contain OIDC tokens or stored secrets.

For an unexpected permission, reproduce it in the simulator, record its trace,
review the user's assigned Role Sets and inspect recent `access.*` audit events.
For an unexpected denial, also verify cluster read-only state and Kafka ACLs.
Local audit is operational evidence, not a tamper-proof centralized trail.
