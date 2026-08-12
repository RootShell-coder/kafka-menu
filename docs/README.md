# Kafka Menu documentation

Use this page to find the guide that matches what you are trying to do. If you are new to Kafka Menu, begin with the [project README](../README.md) and run the local stack before reading the architecture documents.

## I want to run Kafka Menu

- [Run the complete local stack](operations/swarm-deployment.md) — the easiest way to evaluate the application. It includes Kafka and all optional services.
- [Deploy to Kubernetes with Helm](operations/helm-deployment.md) — deploy the application against services that your organization already operates.
- [Configure the server](operations/configuration.md) — environment variables, authentication, Kafka defaults and managed files.

## I operate an existing installation

- [Operations guide](operations/operations.md) — health checks, shutdown, backups, upgrades and first-response troubleshooting.
- [Storage guide](operations/storage.md) — PostgreSQL ownership, migrations, retention and recovery.
- [Access operator guide](operations/access-operator-guide.md) — add users and assign application permissions.
- [Cluster feature recovery](operations/cluster-feature-recovery.md) — recover Kafka feature changes whose final outcome is unclear.

## I need security information

- [Security overview](security/security.md) — what Kafka Menu protects and which controls must still be enforced by Kafka and your platform.
- [Roles and permissions](security/access-model.md) — application groups, capabilities and cluster assignments.
- [Kafka service-account permissions](security/kafka-permissions.md) — broker privileges required for each feature.
- [Secrets and certificates](security/secrets.md) — storage rules and production recommendations.

## I am developing or integrating

- [Development guide](development/development.md) — prerequisites, build steps and tests.
- [HTTP API](api/http-api.md) and [OpenAPI specification](openapi.yaml) — REST endpoints and request formats.
- [gRPC API](api/grpc-api.md) — typed service contract.
- [System architecture](architecture/architecture.md) — components and request flow.
- [Frontend architecture](architecture/frontend-stack.md) — TypeScript source, state and build output.

## Reference material

These documents are detailed references rather than starting points:

- [API design notes](architecture/api-design.md)
- [Performance and watcher diagnostics](architecture/performance.md)
- [Feature comparison](reference/feature-parity.md)
- [Kafka and Sarama API coverage](reference/sarama-coverage.md)
- [Official Kafka documentation links](reference/kafka-documentation.md)
- [Interface screenshots](screenshots/README.md)

## When documentation and code disagree

Treat the implementation as authoritative. The most important sources are:

- runtime configuration: `cmd/kafkamenu-server/config.go`;
- HTTP routes: `internal/httpapi/server.go`;
- authorization capabilities: `internal/access/capability.go`;
- database schema: `internal/storage/migrations/postgres/`;
- typed API: `proto/kafkamenu/v1/kafkamenu.proto`.

When changing one of these contracts, update its tests and documentation in the same pull request.
