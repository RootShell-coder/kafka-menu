# Runtime Configuration

The server reads environment variables once at startup. Invalid security,
database, URL, timeout or Kafka policy values fail startup. Exact parsing and
defaults live in `cmd/kafkamenu-server/config.go`; Docker Swarm development
defaults live in `docker/docker-service.yml`.

## Required Production Settings

| Variable                                            | Purpose                                                                                                                                 |
| --------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------- |
| `AUTH_MODE=required`                                | Disables the unauthenticated development principal.                                                                                     |
| `DATABASE_URL`                                      | PostgreSQL URL. Only `postgres://` and `postgresql://` are supported.                                                                   |
| `PUBLIC_BASE_URL`                                   | Browser-visible HTTPS base URL behind Traefik.                                                                                          |
| `ROOT_PASSWORD_BCRYPT_FILE`                         | Preferred writable bcrypt-verifier file for local-root break-glass login and WebUI rotation. Mount it from a private persistent volume. |
| `ROOT_PASSWORD_BCRYPT_HASH` or `ROOT_PASSWORD_FILE` | Non-rotatable bootstrap alternatives. Do not use raw password in production.                                                            |
| `ROOT_SESSION_SECRET`                               | Stable random signing secret when root login is enabled.                                                                                |
| `OIDC_ENABLED=true`                                 | Enables Keycloak browser authentication.                                                                                                |
| `KEYCLOAK_ISSUER_URL`                               | Back-channel issuer/discovery URL.                                                                                                      |
| `KEYCLOAK_PUBLIC_URL`                               | Browser-visible Keycloak realm URL.                                                                                                     |
| `KEYCLOAK_CLIENT_ID`                                | OIDC client ID.                                                                                                                         |
| `OIDC_SESSION_SECRET`                               | At least 32 random bytes. Tokens are never persisted.                                                                                   |
| `TRUSTED_PROXIES`                                   | Comma-separated Traefik IPs/CIDRs allowed to supply forwarded metadata.                                                                 |

At least one of local-root or OIDC must be configured in required mode.

Generate the initial rotatable verifier without placing the password in command
arguments or environment variables:

```bash
read -rs ROOT_PASSWORD_INPUT
printf '%s\n' "$ROOT_PASSWORD_INPUT" | go run ./cmd/kafkamenu-root-hash > /private/root.bcrypt
unset ROOT_PASSWORD_INPUT
chmod 0600 /private/root.bcrypt
```

## Server And Limits

| Variable                            | Default    | Notes                                                                                                                     |
| ----------------------------------- | ---------- | ------------------------------------------------------------------------------------------------------------------------- |
| `HTTP_ADDR`                         | `:8080`    | Listen address inside the container.                                                                                      |
| `LOG_LEVEL`                         | `info`     | `debug`, `info`, `warn` or `error`.                                                                                       |
| `REQUEST_TIMEOUT`                   | `10s`      | Non-streaming request and Kafka operation timeout.                                                                        |
| `READINESS_TIMEOUT`                 | `2s`       | Per dependency readiness timeout.                                                                                         |
| `READINESS_REQUIRE_KAFKA`           | `false`    | Make Kafka failure fail `/readyz`.                                                                                        |
| `READINESS_REQUIRE_SCHEMA_REGISTRY` | `false`    | Same for Schema Registry.                                                                                                 |
| `READINESS_REQUIRE_KSQLDB`          | `false`    | Same for ksqlDB.                                                                                                          |
| `KAFKA_CONNECT_URL`                 | empty      | Kafka Connect REST endpoint seeded into the initial cluster. Later changes are per-cluster; URL credentials are rejected. |
| `STATIC_ASSETS_MODE`                | `embedded` | Embedded production assets or documented filesystem development mode.                                                     |

Incoming unsafe API bodies are limited to 1 MiB. Message reads and writes have
separate row/byte policy. Schema Registry responses are limited to 16 MiB;
ksqlDB metadata to 8 MiB and pull-query responses to 32 MiB.

## Kafka Scheduler

| Variable                      | Docker default | Purpose                        |
| ----------------------------- | -------------- | ------------------------------ |
| `KAFKA_ADMIN_MAX_CONCURRENCY` | `8`            | Concurrent admin calls.        |
| `KAFKA_ADMIN_QUEUE_DEPTH`     | `256`          | Bounded waiting queue.         |
| `KAFKA_ADMIN_MAX_QUEUE_AGE`   | `30s`          | Reject stale queued work.      |
| `KAFKA_ADMIN_START_INTERVAL`  | `25ms`         | Smooth call starts under load. |

## Initial Cluster Seed

`KAFKA_CLUSTER_ID`, `KAFKA_CLUSTER_NAME`, `KAFKA_BOOTSTRAP_SERVERS`,
required `KAFKA_VERSION`, `KAFKA_CLUSTER_READONLY`, TLS/SASL/network/produce policy variables,
`SCHEMA_REGISTRY_URL` and `KSQLDB_URL` seed the initial cluster once. Later
cluster changes are owned by PostgreSQL and the WebUI. Platform URLs must not
contain credentials.

Set `INITIAL_CLUSTER_SEED_ENABLED=false` to run without an environment-seeded
cluster. In this mode Kafka seed fields are not validated or written and the
first connection can be created in WebUI. This setting does not delete cluster
rows already present in PostgreSQL; it only disables startup seeding.

Every WebUI/API-created cluster requires an explicit Kafka version selected
from the versions supported by the bundled Sarama release. Empty, `auto` and
`default` values are rejected. The stored value is the request compatibility
ceiling; broker `ApiVersions` remains a capability check and is not treated as
an exact Kafka product-version source.

## Managed Material Volumes

| Variable                 | Purpose                                          |
| ------------------------ | ------------------------------------------------ |
| `CERTIFICATE_VOLUME_DIR` | Managed CA/client certificate/private-key files. |
| `KERBEROS_VOLUME_DIR`    | Managed krb5 config, keytab and ccache files.    |

The container directories must be `0700`; material files are `0600`. Browser
requests provide logical IDs and bytes, never server paths. Material is
write-only: list metadata, add, replace and delete are supported; reading or
downloading content is forbidden.

## Proxy And Cookies

Forwarded client IP, scheme and host are accepted only from `TRUSTED_PROXIES`.
Session and CSRF cookies receive `Secure` only for direct TLS or trusted
forwarded HTTPS. Configure Traefik and the public URLs consistently or OIDC
redirect and cookie flows will fail.
