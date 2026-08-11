# Kafka Menu Technical Documentation

This directory is the technical documentation entry point for Kafka Menu. The
running product is a Go HTTP server with an embedded TypeScript/Vite WebUI,
PostgreSQL state, Kafka administration through Sarama, Keycloak OIDC identity
and a separate local-root break-glass login.

## Start here

- [Architecture](architecture/architecture.md): components, package boundaries and request flows.
- [Development guide](development/development.md): repository workflow and tests.
- [Operations guide](operations/operations.md): health, recovery and observability.
- [Security model](security/security.md): identity, authorization and secrets.
- [HTTP API](api/http-api.md) and [OpenAPI](openapi.yaml): HTTP contracts.
- [Docker Swarm](operations/swarm-deployment.md): build and deploy the complete
  example as a Swarm stack.
- [Helm deployment](operations/helm-deployment.md): deploy only the production
  Kafka Menu application to Kubernetes.

## Documentation map

### Architecture and product design

- [System architecture](architecture/architecture.md)
- [API design](architecture/api-design.md)
- [Frontend stack](architecture/frontend-stack.md)
- [Watcher, cache and performance](architecture/performance.md)
- [Web migration decisions](architecture/web-migration.md)

### API contracts

- [HTTP API](api/http-api.md)
- [gRPC API](api/grpc-api.md)
- [Swagger usage](api/swagger.md)
- [OpenAPI specification](openapi.yaml)

### Security and access

- [Security model](security/security.md)
- [Authorization model](security/access-model.md)
- [Access-model migration 030](security/access-model-migration.md)
- [Kafka permissions](security/kafka-permissions.md)
- [Secret and certificate storage](security/secrets.md)
- [Release security review](security/security-review.md)

### Operations and deployment

- [Operations guide](operations/operations.md)
- [Runtime configuration](operations/configuration.md)
- [PostgreSQL storage](operations/storage.md)
- [Access operator guide](operations/access-operator-guide.md)
- [Cluster feature recovery](operations/cluster-feature-recovery.md)
- [Docker Swarm deployment](operations/swarm-deployment.md)
- [Production Helm deployment](operations/helm-deployment.md)

### Development and testing

- [Development guide](development/development.md)
- [Release code decomposition review](development/code-decomposition-review.md)
- [File size limits](development/file-size-limits.md)
- [Vendored dependency modifications](development/vendor-modifications.md)

### Feature references

- [AKHQ/Kafbat feature parity](reference/feature-parity.md)
- [Kafka platform and Sarama coverage](reference/sarama-coverage.md)
- [Official Apache Kafka documentation](reference/kafka-documentation.md)

### Supporting assets

- [Interface screenshots](screenshots/README.md)
- [`sql/`](sql/): operator SQL reports and rollback scripts.
- `../internal/doctest/` contains Go contract tests for documentation size,
  OpenAPI and deployment assets; `docs/` remains reader-facing.

## Placement rules

- Put a document in the narrowest matching thematic directory above.
- Keep `README.md` and `openapi.yaml` here as stable entry points. Development
  policies belong in `development/`; obsolete documents should be removed.
- Keep generated or executable supporting material next to its owning contract,
  except shared operator SQL, which belongs in `sql/`.
- Link with relative Markdown links; use repository-relative paths only in
  commands or source-code references.
- Update this index whenever a document is added, moved or retired.

## Sources of truth

Documentation describes the implementation but does not replace these contracts:

1. HTTP route registration: `internal/httpapi/server.go`.
2. HTTP DTOs: `internal/httpapi/responses.go`, `cluster_mapping.go` and
   `platform_responses.go`.
3. Typed API contract: `proto/kafkamenu/v1/kafkamenu.proto`.
4. Authorization catalog: `internal/access/capability.go`.
5. PostgreSQL schema: `internal/storage/migrations/postgres/`.
6. Runtime configuration: `cmd/kafkamenu-server/config.go`.

When a contract changes, update the relevant source, tests, documentation and
`openapi.yaml` in the same change set.
