# Development Guide

## Prerequisites

- Go version from `go.mod`;
- Node.js compatible with `web/package-lock.json`;
- Docker Swarm for the integrated stack;
- PostgreSQL 18 test database for storage integration tests.

## Repository Layout

```text
cmd/kafkamenu-server/   process wiring and middleware
internal/               Core, services, storage and transports
proto/kafkamenu/v1/     target typed API contract
web/src/                TypeScript presentation
web/assets/static/      generated Vite output embedded by Go
docker/                 local example stack and image build files
kubernetes/kafkamenu/   production application Helm chart
docs/                   technical documentation and OpenAPI
```

Keep Go and WebUI files split by one logical responsibility. Core packages must
remain independent from presentation. New Kafka writes require capability,
readonly, confirmation/idempotency and audit coverage before WebUI exposure.

## Fast Verification

```powershell
$env:GOCACHE=(Resolve-Path .cache\go-build)
go test ./...

Set-Location web
npm ci
npm run build
```

`npm ci` is needed only when dependencies are absent or the lockfile changed.
The production build runs TypeScript checking before Vite output.

## Static And Race Checks

```powershell
go vet ./...
go test -race ./internal/identity ./internal/kafka ./internal/httpapi ./internal/operations
go test ./internal/doctest
```

The docs test parses OpenAPI as YAML, validates local references and unique
operation IDs, then checks that every registered HTTP route family appears in
the specification.

## PostgreSQL Integration

Use only the dedicated `kafkamenu_test` database. Storage tests truncate their
tables and must never point at the application database.

```powershell
$env:POSTGRES_TEST_DATABASE_URL = "postgres://kafkamenu:kafkamenu@127.0.0.1:25432/kafkamenu_test?sslmode=disable"
go test ./internal/storage -count=1
```

## WebUI Verification

Build or recreate the app after source changes with the
[local Docker Swarm environment](../operations/swarm-deployment.md). Browser checks should
cover desktop and 390x844 mobile sizes, console/network failures, modal overflow
and durable operation completion. Never run mutation checks against a
production cluster.

## Contract Change Checklist

1. Change Core and tests.
2. Change HTTP DTO/handler or protobuf service.
3. Update `docs/openapi.yaml` and `docs/api/grpc-api.md` as applicable.
4. Update capability/security and audit documentation.
5. Update the approved active plan in the same change set, when one exists.
6. Run Go, docs, race and Vite checks.
