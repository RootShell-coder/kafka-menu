# Kafka Menu

[![Build development image and tests](https://github.com/RootShell-coder/kafka-menu/actions/workflows/container.yml/badge.svg)](https://github.com/RootShell-coder/kafka-menu/actions/workflows/container.yml)
[![Build and publish production image](https://github.com/RootShell-coder/kafka-menu/actions/workflows/container.yml/badge.svg)](https://github.com/RootShell-coder/kafka-menu/actions/workflows/container.yml)

Kafka Menu is a web interface for managing and monitoring Apache Kafka. It provides one place to inspect brokers, topics, messages and consumer groups, and to work with ACLs, Schema Registry, Kafka Connect and ksqlDB.

The application consists of a Go server and an embedded browser interface. It stores configuration, access rules, audit history and long-running operations in PostgreSQL.

![Kafka Menu overview](docs/screenshots/overview.png)

## What you can do

- inspect brokers, topics, partitions and consumer groups;
- browse and publish Kafka messages;
- create and change topics, ACLs, quotas and SCRAM users;
- manage schemas, Kafka Connect connectors and ksqlDB queries;
- assign application roles without replacing Kafka's own ACL enforcement;
- review an audit trail and long-running operations.

## Try it locally

The included Docker Swarm stack starts Kafka Menu and a complete test environment: PostgreSQL, Keycloak, three Kafka brokers, Schema Registry, Kafka Connect and ksqlDB.

You need Docker Engine 27 or later and at least 8 GiB of available memory.

```sh
docker swarm init
docker build -f docker/Dockerfile --target development -t kafkamenu:dev .
docker build -f docker/Dockerfile.connect -t kafkamenu-connect:8.3.0 .
docker stack deploy --resolve-image never -c docker/docker-service.yml kafkamenu
```

Wait until every service has one running replica:

```sh
docker stack services kafkamenu
```

Then open <http://localhost:8080>. Use the local root account with password `root`, or one of the test Keycloak users (`alice`, `bob` or `carol`) with a password matching the username.

> The bundled passwords, plaintext Kafka listeners and default secrets are for local testing only. Do not expose this stack to a shared network.

For troubleshooting, port details and cleanup instructions, see the [local deployment guide](docs/operations/swarm-deployment.md).

## Production deployment

The Helm chart in `kubernetes/kafkamenu` deploys Kafka Menu itself. It expects PostgreSQL, Kafka and an identity provider to exist already. Start with the [Helm deployment guide](docs/operations/helm-deployment.md), then review the [runtime configuration](docs/operations/configuration.md) and [security guide](docs/security/security.md).

Production deployments should use the `production` container target (or a released GHCR image), HTTPS, external Secrets, authenticated and encrypted Kafka connections, and a persistent PostgreSQL database.

## Documentation

- [Documentation home](docs/README.md) — choose a guide by task;
- [Development](docs/development/development.md) — build and test the code;
- [Operations](docs/operations/operations.md) — health, backups and incidents;
- [HTTP API](docs/api/http-api.md) — API overview and authentication;
- [Architecture](docs/architecture/architecture.md) — internal design.

## License

Kafka Menu is licensed under the [GNU General Public License v3.0](LICENSE).
