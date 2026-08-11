# Secret Backend Design

This document records the current secret-storage decision and deferred hardening
options. Clusters keep only a logical `secret_ref`; presentation and export APIs
never return the reference or saved secret values.

## Current Production Scope

The existing PostgreSQL `kafka_secrets` table stores secret fields without
application-level encryption. This is an explicitly accepted interim risk and
does not block the current production build.

- Restrict database, dump and backup access to the same level as other
  production credentials.
- Keep secret values out of browser responses, logs, audit events, exports and
  test fixtures.
- Continue using logical `secret_ref` values so storage can be hardened later
  without changing presentation contracts.

## PostgreSQL Backend

Encrypted PostgreSQL payloads are a deferred hardening option for installations
that already operate the application database.

- Persist an encrypted, versioned payload rather than individual plaintext
  credential columns.
- Use authenticated encryption and a new random nonce for every write.
- Supply the encryption key through a container secret/file outside PostgreSQL.
- Never write the key, plaintext payload or decrypted fields to logs, audit,
  metrics, exports or fixtures.
- Key rotation must support decrypting the previous key version and rewriting
  records with the active version.

Database backups contain ciphertext but remain sensitive and require the normal
PostgreSQL backup access controls. Encryption-key backup and rotation are a
separate operator responsibility.

## Filesystem Backend

The deferred `filesystem` backend stores managed secret files under one
configured root directory on a volume mounted into the application container.

- The configured root is operator-owned; API requests use logical IDs and cannot
  provide absolute or relative filesystem paths.
- Resolve and verify every target remains below the configured root.
- Create the root with mode `0700` and secret files with mode `0600`.
- Write a temporary file in the same directory, sync it, then atomically rename
  it over the target.
- Reject symlinks and non-regular files when reading or replacing a secret.
- Do not serve the directory through the static web handler.

The volume may be a dedicated Docker volume/PVC or be populated by Kubernetes
Secret, CSI, or External Secrets. Volume encryption, backup and recovery are
deployment responsibilities.

## Configuration Contract

Possible future runtime configuration:

```text
SECRET_BACKEND=postgres|filesystem
SECRET_ENCRYPTION_KEY_FILE=/run/secrets/kafkamenu-secret-key
SECRET_FILES_DIR=/var/lib/kafkamenu/secrets
```

These variables are not required by the current PostgreSQL implementation. Once
the optional backend selection is implemented, startup must fail when the
selected backend is incomplete or filesystem ownership/permissions are unsafe.

## Shared Rules

- Keep Kafka credentials, TLS material and future root verifier data behind a
  narrow core interface independent from HTTP/UI code.
- Never return saved values to the browser. Update requests use write-only
  fields and an omitted field means "keep existing value".
- Cluster Create/Edit supports write-only PLAIN/SCRAM username-password,
  OAUTHBEARER client credentials and GSSAPI user/password, keytab or ccache
  configuration. Replacing credentials clears fields
  belonging to other mechanisms, runs candidate Kafka preflight and commits
  credentials with cluster/TLS/audit in one PostgreSQL transaction.
- OAUTHBEARER persists the token endpoint, client ID, client secret, scopes and
  Kafka extensions in the sensitive Kafka credential row. The current
  plaintext PostgreSQL-secret risk applies to the client secret. Access and
  refresh tokens exist only inside the in-memory reusable token source and are
  never returned, exported, audited or persisted. Token endpoint redirects are
  rejected and response bodies are excluded from operator errors.
- GSSAPI uses managed logical config/keytab/ccache references under the
  server-owned volume. The UI can list and select metadata but cannot read,
  download or address files by path. Changing GSSAPI settings requires a full
  write-only credential replacement; an unchanged Edit retains the saved row.
- Audit only the backend, logical reference, operation and success/failure; do
  not audit payload sizes, paths supplied by users or secret fields.
- Cluster export/import omits secret references and values.
- Add redaction, traversal, symlink, permissions, atomic-write, encryption and
  key-rotation tests before enabling production writes.
