# Development guide

This guide explains how to build and test Kafka Menu from source. For a first look at the running product, use the [local Docker stack](../operations/swarm-deployment.md).

## What you need

- Go 1.25.0 (the exact version is declared in `go.mod`);
- Node.js compatible with `web/package-lock.json`;
- Docker Engine with Swarm enabled for the integration environment;
- PostgreSQL 18 only when running storage integration tests.

## Repository layout

```text
cmd/kafkamenu-server/   application entry point and HTTP middleware
internal/               backend features, Kafka clients and storage
proto/kafkamenu/v1/     typed API definitions
web/src/                TypeScript browser interface
web/assets/static/      generated browser files embedded in the Go binary
docker/                 container builds and the local test stack
kubernetes/kafkamenu/   production Helm chart
docs/                   guides and API specifications
```

## Run the backend tests

From the repository root:

```sh
go test ./...
```

On Windows, set a repository-local cache if the default Go cache is not writable:

```powershell
$env:GOCACHE = (Resolve-Path .cache\go-build)
go test ./...
```

## Build the web interface

```sh
cd web
npm ci
npm run build
```

`npm ci` installs the exact dependency versions from the lock file. The build checks TypeScript before Vite writes the production files.

## Run the backend locally

You can run the server from source for development without Docker. Set the minimal environment and run the binary or use `go run`:

```sh
# development defaults shown; see `docs/operations/configuration.md` for full options
AUTH_MODE=development \
	HTTP_ADDR=:8080 \
	LOG_LEVEL=debug \
	REQUEST_TIMEOUT=10s \
	go run -ldflags "-X main.version=dev" ./cmd/kafkamenu-server
```

Or build and run the binary:

```sh
go build -o kafkamenu-server ./cmd/kafkamenu-server
AUTH_MODE=development HTTP_ADDR=:8080 ./kafkamenu-server
```

The server exposes a lightweight `healthcheck` command that the Docker image uses. Run it locally to validate readiness without starting the HTTP listener:

```sh
./kafkamenu-server healthcheck
# or when using `go run`:
go run ./cmd/kafkamenu-server healthcheck
```

## Run the complete application

The application needs PostgreSQL and is most useful with Kafka. Build and start the supplied stack instead of configuring every dependency by hand. The `docker/Dockerfile` defines a `HEALTHCHECK` that invokes the server `healthcheck` command.

```sh
docker swarm init
docker build -f docker/Dockerfile --target development -t kafkamenu:dev .
docker build -f docker/Dockerfile.connect -t kafkamenu-connect:8.3.0 .
docker stack deploy --resolve-image never -c docker/docker-service.yml kafkamenu
```

Open <http://localhost:8080> after `docker stack services kafkamenu` shows one replica for every service.

## Additional checks

Run these before submitting a substantial backend or contract change:

```sh
go vet ./...
go test ./internal/doctest
go test -race ./internal/identity ./internal/kafka ./internal/httpapi ./internal/operations
```

The documentation tests validate the OpenAPI file, operation IDs, documented route families and repository policies.

## PostgreSQL integration tests

Storage tests delete data from their target database. Always use the dedicated `kafkamenu_test` database created by the local stack—never an application or production database.

```powershell
$env:POSTGRES_TEST_DATABASE_URL = "postgres://kafkamenu:kafkamenu@127.0.0.1:15432/kafkamenu_test?sslmode=disable"
go test ./internal/storage -count=1
```

## Before changing an API or Kafka operation

Update all layers affected by the change:

1. backend behavior and tests;
2. HTTP handler/DTO or protobuf service;
3. `docs/openapi.yaml` or `docs/api/grpc-api.md`;
4. authorization capability and audit behavior;
5. browser interface, if the feature is user-facing.

New Kafka write operations must enforce the application capability and the cluster's read-only setting. They also need input validation, confirmation or idempotency where appropriate, and an audit record.
