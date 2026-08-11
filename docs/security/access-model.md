# AKHQ-like Authorization Model

## Boundary

Keycloak remains the OIDC authentication provider. Kafka Menu validates the
principal identity but ignores Keycloak realm roles, client roles and groups for
authorization. PostgreSQL stores every Kafka Menu role, group and principal
assignment. Kafka ACL and Kafka credentials remain the lower enforcement layer.

The internal OIDC identity key is always the validated issuer plus immutable
subject. A normalized, verified email is mandatory and unique across locally
active OIDC identities, but is used only for search and display; changing an
email never transfers assignments between subjects. Deleting the local identity
releases its email without deleting the upstream Keycloak account.

The model follows the useful structure of AKHQ without copying its external
identity mapping:

```text
principal -> multiple local groups -> role bindings -> resource/action permissions
                                      + cluster patterns
                                      + resource patterns
```

## Web administration

- **Users** lists identities observed from Keycloak and atomically replaces the
  complete set of locally assigned Kafka Menu groups.
- **Groups** binds roles and applies optional regular-expression scopes to
  cluster and Kafka resource names. Direct capability grants are migrated to
  dedicated roles and are no longer accepted by the API or WebUI.
- **Roles** manages reusable resource/action permission sets. Builtin `admin`,
  `reader` and `no-roles` roles are immutable; custom roles are editable.

These screens never read Keycloak roles or groups.

## Roles

A role is a reusable named collection of resource/action permissions.

Resources:

- `CLUSTER`, `NODE`, `TOPIC`, `TOPIC_DATA`, `CONSUMER_GROUP`;
- `ACL`, `SCRAM`, `QUOTA`;
- `SCHEMA`, `CONNECT_CLUSTER`, `CONNECTOR`, `KSQLDB`;
- `AUDIT`, `SETTINGS`, `SECRET`, `USER_ADMIN`.

Actions:

- common: `READ`, `CREATE`, `UPDATE`, `DELETE`;
- configuration: `READ_CONFIG`, `ALTER_CONFIG`;
- consumer groups: `UPDATE_OFFSET`, `DELETE_OFFSET`, `REMOVE_MEMBER`;
- Kafka operations: `MANAGE_PARTITIONS`, `DELETE_RECORDS`, `PRODUCE`,
  `UNMASK`, `MANAGE_MASKING`, `ELECT_LEADER`, `ELECT_UNCLEAN_LEADER`,
  `UPDATE_FEATURES`;
- platform: `EXECUTE`, `CONTROL_STATE`, `MANAGE`.

Unsupported resource/action pairs are rejected. Existing server capabilities
remain the stable route-level enforcement identifiers and are derived from
resource/action permissions. HTTP handlers never authorize by role or group
name.

Migration `034_canonical_access_resources.sql` renames stored legacy
`KAFKA_CONNECT` permissions to `CONNECTOR` and `GROUP` permissions to
`USER_ADMIN`. It preserves action order, role bindings, scopes and assignments,
and can be safely reapplied. New API requests containing legacy or otherwise
unsupported resource/action pairs are rejected before storage mutation.
Migration `035_granular_connector_permissions.sql` splits the former Connect
read into `CONNECT_CLUSTER:READ` and `CONNECTOR:READ`, then replaces broad
`CONNECTOR:MANAGE` with `CREATE`, `UPDATE`, `DELETE` and `CONTROL_STATE`. This
matches the previous route-level decisions without adding mutation access.
Migration `036_granular_governance_permissions.sql` similarly replaces broad
ACL, SCRAM and Quota management with create/update/delete pairs. Preview and
apply phases of the same destructive operation require the same delete right.
Migration `037_granular_secret_permissions.sql` replaces `SECRET:MANAGE` with
metadata read plus create/update/delete lifecycle rights. It removes the unused
`SETTINGS:MANAGE` pair because the Settings API is read-only.

`TOPIC_DATA:UNMASK` maps to the dedicated `message.unmask` capability and is
not included in the builtin reader role. `TOPIC_DATA:MANAGE_MASKING` controls
the server-side topic/JSON-path masking policy. Both are dangerous permissions;
the immutable builtin admin role receives them through the complete catalog.
Unmasked reads are audited without payload data, while policy updates require
an exact confirmation and commit the setting with its success audit event.
Migration `038_granular_cluster_permissions.sql` replaces `CLUSTER:MANAGE`
with create/update/delete, configuration export and configuration import rights.
Selecting an assigned cluster and testing its connection remain read actions.
Migration `039_granular_user_admin_permissions.sql` replaces the final broad
`USER_ADMIN:MANAGE` permission with read/create/update/delete. Users, Role Sets
and Role Catalog require read; each mutation and WebUI button checks its exact
lifecycle capability.

The capability catalog also publishes operator-facing metadata without changing
the stored permission or authorization decision. The Role Catalog groups current
pairs into `Kafka`, `Governance`, `Platform` and `System`, uses workflow labels
such as `Topic data`, `Schema Registry` and `User administration`, and marks
writable or dangerous actions. Multiple route capabilities that resolve to the
same resource/action pair are displayed as one selectable permission.

## Role lifecycle

Builtin role definitions live in `internal/access`, carry a positive definition
version and are reconciled atomically after database migration. Reconciliation
may update only rows whose kind is already `builtin`; normal storage and API
upserts cannot change builtin permissions or downgrade a newer definition.

Custom roles can be cloned into an independent ID. A free custom role may be
deleted permanently. A role referenced by Role Sets returns a usage preview and
must be archived instead: its existing bindings continue to authorize until an
operator removes them, while new Role Sets cannot bind the archived role.
Archived roles remain visible in the Role Catalog with their lifecycle state and
cannot be edited or selected for a new binding.

## Groups

A group contains one or more role bindings. Each binding contains:

- `role_id`;
- optional `cluster_patterns` regular expressions;
- optional `resource_patterns` regular expressions.

Empty pattern lists mean unrestricted. Every supplied pattern must compile as
a Go regular expression before storage. A permission is allowed when at least
one binding grants its resource/action and both cluster and target resource
match that binding. Multiple groups and bindings are combined by union; the
first model has no deny rules.

Builtin groups remain immutable:

- `admin`: unrestricted administration roles;
- `reader`: safe read roles;
- `no-roles`: authenticated but without application permissions;
- `root`: local-only break-glass identity with the same application policy as
  admin. It is never assignable to an OIDC principal.

## Assignments

An OIDC principal may belong to multiple Kafka Menu groups. Assignments are
local rows keyed by `(principal_source, principal_id, group_id)`. Removing the
last group leaves the principal authenticated but unauthorized (`no-roles`
semantics). Local root does not use ordinary assignments.

Multiple assigned Role Sets use additive union semantics: every matching role
binding contributes its allowed capabilities and scopes, and a capability is
allowed when at least one binding matches the complete target. Assignment
order does not change the result. There are no implicit deny rules and no deny
override; such rules require a separate design review. An OIDC identity with no
assigned set, only `no-roles`, missing sets, or no applicable scoped binding is
authenticated but receives an explicit default-deny result.

Successful role/group/assignment mutations and their audit event commit in one
PostgreSQL transaction. Audit records capture the effective matching groups,
roles and decision reason without OIDC tokens or secret material.

## WebUI

The access screen is user-first rather than group-first:

1. Users table: server-side search, sorting and pagination by verified email,
   assigned role set, resulting role and last-seen time. Dedicated With roles
   and Without roles filters make unprovisioned identities visible even in a
   directory containing hundreds of Keycloak principals.
2. Clicking a user expands an inline management card beneath that row; clicking
   the same row again closes it. The card keeps Save roles, Remove access,
   Suspend/Activate, Revoke sessions and Delete user visible above searchable
   role-set cards. The right details pane is information-only.
3. The `Roles & groups` workspace mode contains Role Sets and Roles submodes.
   Role Sets define a set name, description and role bindings with multiple
   cluster/resource regex scopes. A role has at most one binding in a set;
   several scopes are expressed as arrays on that binding. Every custom set
   records its immutable creator identity as owner. Saving an empty set stores
   an explicit `no-roles` binding, so it remains an explainable default-deny
   assignment rather than an implicit special case.
4. Roles mode provides the resource/action permission matrix.

`Users` is the only access-management item in the main navigation. Roles and
groups are internal modes of that workspace, not separate screens. The Users
workspace loads the safe cluster catalog itself, so the effective-access
simulator never depends on first visiting the Clusters screen; the active
cluster is retained as a fallback when the catalog is unavailable.

Builtin rows are inspectable but immutable. Regex fields show validation errors
before Save. Dangerous permissions and unrestricted scopes are visually marked.

Known-user details expose Active/Suspended state, first/last seen timestamps
and the count of process-local OIDC sessions. Suspending is an audited database
mutation, preserves Role Set assignments for later activation, and revokes all
current Kafka Menu OIDC sessions. Sessions can also be revoked independently.
Local deletion atomically removes Kafka Menu role and cluster assignments,
requires exact verified-email confirmation, releases the email uniqueness
reservation and never deletes the Keycloak account.

On wide screens the information pane can be collapsed and restored. This
layout preference is stored in browser local storage; narrow screens continue
to use the existing details drawer.

The Users table deliberately avoids bulk selection and bulk mutations. Role
assignment, access removal, suspension, activation, session revocation and
deletion are performed from one expanded user card at a time, keeping the
target and confirmation context visible.

Role and Role Set editors request a server-side diff before every save. The
preview lists additions, removals and all currently assigned identities affected
by the definition. Adding a dangerous/write permission, a new role binding or a
wider cluster/resource scope requires an exact typed confirmation. The access
simulator uses the same effective-access evaluator and explains the precise Role
Set, role and binding that allowed or denied a hypothetical operation.

Every saved role and Role Set definition has a monotonically increasing version
and an immutable PostgreSQL snapshot. Operators can inspect previous names,
descriptions, permissions and bindings from the Users workspace. Restore never
rewrites a snapshot or audit event: after exact typed confirmation it copies the
chosen snapshot into a new current version and commits that mutation together
with its success audit event.

Route guards, mutation guards and the simulator call the same server-side
`EffectiveAccess.Evaluate` entry point with the same capability, typed target
and cluster policy. WebUI capability state only controls presentation; every
HTTP mutation and resource-scoped read is independently authorized by the
server and Kafka ACLs remain the lower enforcement boundary.

Typed access list/detail/search/preview/simulate/diff contracts support bounded
timeouts and context cancellation. High-cardinality lists also accept filter,
sort, field mask and opaque page-token controls. Explicit access mutations build
the authorization decision and sanitized audit payload before opening the
storage mutation, then commit the mutation, version snapshot and success audit
atomically. An audit insert failure rolls the whole transaction back.
