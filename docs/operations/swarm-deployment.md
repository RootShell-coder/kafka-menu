# Run the Local Docker Stack

This is the quickest way to try Kafka Menu. The stack is intended for local development and evaluation, not production.

The example Swarm stack runs Kafka Menu, PostgreSQL, Keycloak, three Kafka
brokers, Schema Registry, ksqlDB and Kafka Connect on one overlay network.
PostgreSQL bootstrap SQL and the Keycloak realm are delivered as Swarm configs.
Persistent data uses named volumes.

All three Kafka services run as combined KRaft broker/controller nodes. The
controller quorum has three voters, so it remains available after one Kafka
service fails. Controller traffic uses Swarm `tasks.*` DNS records so quorum
members can discover one another as soon as their controller listeners pass
the Swarm health checks. Verify broker readiness separately after deployment.

## Prerequisites

- a Docker Swarm manager;
- Docker Engine 27 or later;
- at least 8 GiB of memory for the complete example;
- access to Docker Hub, Quay and the Google Container Registry;
- a registry reachable by every node for a multi-node deployment.

Initialize a local test Swarm when necessary:

```sh
docker swarm init
```

## Build Development and Production Images

Run the builds from the repository root. The development target contains the Go
toolchain and source tree. Build the image first, then run the tests inside the
completed development image:

```sh
docker build -f docker/Dockerfile \
  --target development \
  --build-arg VERSION=local \
  -t kafkamenu:dev .

docker run --rm --entrypoint go kafkamenu:dev test ./...
```

The production target does not execute tests. Its final distroless image
contains the application binary, required runtime directories and the GNU GPL
v3 license at `/licenses/LICENSE`:

```sh
docker build -f docker/Dockerfile \
  --target production \
  --build-arg VERSION=local \
  --build-arg REVISION=local \
  -t kafkamenu:prod .
```

Build the Kafka Connect runtime image separately:

```sh

docker build -f docker/Dockerfile.connect \
  --build-arg CONFLUENT_VERSION=8.3.0 \
  -t kafkamenu-connect:8.3.0 .
```

The local Swarm uses `kafkamenu:dev` by default. To deploy the production image,
set `KAFKAMENU_IMAGE=kafkamenu:prod` when running `docker stack config` and
`docker stack deploy`. Local tags are sufficient only for a single-node Swarm.
For multiple nodes, push the production and Kafka Connect images to a registry.

## Validate and Deploy

Validate interpolation, configs and the Swarm schema:

```sh
docker stack config -c docker/docker-service.yml
```

Deploy on a single-node Swarm using the local image tags:

```sh
docker stack deploy --resolve-image never \
  -c docker/docker-service.yml \
  kafkamenu
```

Swarm does not implement Compose startup dependencies. Services can restart
while PostgreSQL, Keycloak and Kafka become available. Wait until every service
reports one running replica:

```sh
docker stack services kafkamenu
```

The expected services are:

- `kafkamenu_app`;
- `kafkamenu_postgres`;
- `kafkamenu_keycloak`;
- `kafkamenu_kafka-1`;
- `kafkamenu_kafka-2`;
- `kafkamenu_kafka-3`;
- `kafkamenu_schema-registry`;
- `kafkamenu_ksqldb`;
- `kafkamenu_kafka-connect`.

## Verify the Runtime

| Service         | Endpoint                                             |
| --------------- | ---------------------------------------------------- |
| Kafka Menu      | `http://localhost:8080`                              |
| Keycloak        | `http://localhost:18081`                             |
| PostgreSQL      | `localhost:15432`                                    |
| Kafka           | `localhost:9092`, `localhost:9094`, `localhost:9096` |
| Schema Registry | `http://localhost:8081`                              |
| ksqlDB          | `http://localhost:8088`                              |
| Kafka Connect   | `http://localhost:8083`                              |

At minimum, verify:

```sh
curl --fail http://localhost:8080/healthz
curl --fail http://localhost:8080/readyz
curl --fail http://localhost:18081/realms/kafkamenu/.well-known/openid-configuration
curl --fail http://localhost:8081/subjects
curl --fail http://localhost:8088/info
curl --fail http://localhost:8083/connectors
```

The checked-in defaults are for local evaluation only. Replace database,
local-root, OIDC and installer secrets before any shared deployment.

## Update or Remove

Rebuild changed local images and repeat `docker stack deploy`. Remove the stack
without deleting its named volumes:

```sh
docker stack rm kafkamenu
```

Named volumes are intentionally retained. Delete them only when an explicit
data reset is required and the target volume names have been verified.
