FROM node:24-bookworm AS web-build

WORKDIR /src/web

COPY web/package.json web/package-lock.json ./
RUN --mount=type=cache,target=/root/.npm npm ci

COPY web/index.html web/tsconfig.json web/vite.config.mjs ./
COPY web/src ./src
RUN npm run build

FROM golang:1.25-bookworm AS build-base

ARG TARGETOS=linux
ARG TARGETARCH=amd64

RUN if [ "${TARGETOS}" != "linux" ] || [ "${TARGETARCH}" != "amd64" ]; then \
      echo "Kafka Menu container builds support only linux/amd64 (requested ${TARGETOS}/${TARGETARCH})" >&2; \
      exit 1; \
    fi

WORKDIR /src

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download

COPY . .
COPY --from=web-build /src/web/assets/static ./web/assets/static

FROM build-base AS development

ARG VERSION=dev
ARG APP_PACKAGE=./cmd/kafkamenu-server

RUN --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -buildvcs=false \
      -ldflags="-X main.version=${VERSION}" \
      -o /out/kafkamenu-server ${APP_PACKAGE}

ENV AUTH_MODE=development \
    HTTP_ADDR=:8080 \
    HEALTHCHECK_URL=http://127.0.0.1:8080/healthz \
    LOG_LEVEL=debug

EXPOSE 8080

HEALTHCHECK --interval=10s --timeout=3s --start-period=10s --retries=3 \
  CMD ["/out/kafkamenu-server", "healthcheck"]

ENTRYPOINT ["/out/kafkamenu-server"]

FROM build-base AS production-build

ARG VERSION=dev
ARG APP_PACKAGE=./cmd/kafkamenu-server

RUN --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -buildvcs=false -trimpath \
      -ldflags="-s -w -X main.version=${VERSION}" \
      -o /out/kafkamenu-server ${APP_PACKAGE}

FROM busybox:1.37 AS runtime-files

RUN mkdir -p /var/lib/kafkamenu/certificates /var/lib/kafkamenu/kerberos \
    && chmod 0700 /var/lib/kafkamenu/certificates /var/lib/kafkamenu/kerberos

FROM gcr.io/distroless/static-debian12:nonroot AS production

ARG VERSION=dev
ARG REVISION=unknown
ARG SOURCE=https://github.com/RootShell-coder/kafka-menu

LABEL org.opencontainers.image.title="Kafka Menu" \
      org.opencontainers.image.description="Web UI and API server for Kafka cluster operations" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}" \
      org.opencontainers.image.source="${SOURCE}" \
      org.opencontainers.image.vendor="RootShell-coder" \
      org.opencontainers.image.licenses="GPL-3.0-only"

WORKDIR /app

COPY LICENSE /licenses/LICENSE
COPY --from=production-build /out/kafkamenu-server /app/kafkamenu-server

# Empty named volumes inherit these ownership and permission defaults on first
# mount, allowing the non-root server to manage write-only material without an
# init container.
COPY --from=runtime-files --chown=65532:65532 /var/lib/kafkamenu /var/lib/kafkamenu

ENV AUTH_MODE=required \
    HTTP_ADDR=:8080 \
    HEALTHCHECK_URL=http://127.0.0.1:8080/healthz \
    LOG_LEVEL=info \
    REQUEST_TIMEOUT=10s \
    PUBLIC_BASE_URL=http://localhost:8080 \
    DATABASE_URL=postgres://kafkamenu:kafkamenu@postgres:5432/kafkamenu?sslmode=disable \
    KEYCLOAK_ISSUER_URL=http://keycloak:8080/realms/kafkamenu \
    KEYCLOAK_CLIENT_ID=kafkamenu-web \
    OIDC_ENABLED=false \
    OIDC_SESSION_TTL=8h \
    AUDIT_INCLUDE_OIDC_EMAIL=false \
    KAFKA_CLUSTER_ID=local-kafka \
    KAFKA_CLUSTER_NAME="Local Kafka" \
    KAFKA_VERSION=4.0.0 \
    KAFKA_CLUSTER_READONLY=true \
    KAFKA_BOOTSTRAP_SERVERS=kafka-1:29092 \
    SCHEMA_REGISTRY_URL=http://schema-registry:8081 \
    KSQLDB_URL=http://ksqldb:8088

EXPOSE 8080

HEALTHCHECK --interval=10s --timeout=3s --start-period=10s --retries=3 \
  CMD ["/app/kafkamenu-server", "healthcheck"]

USER nonroot:nonroot

ENTRYPOINT ["/app/kafkamenu-server"]
