# Swagger / OpenAPI

`docs/openapi.yaml` is the OpenAPI 3.0.3 contract for the currently reachable
HTTP/JSON and SSE API. It is documentation, client-generation input and a drift
check; it does not replace server-side authorization or validation.

OpenAPI 3.0.3 is used deliberately for compatibility with self-managed GitLab
Swagger viewers. In GitLab, open the file and select **Display rendered file**.

## Local Swagger UI

Run Swagger UI without changing the Kafka Menu container:

```powershell
docker run --rm -p 18090:8080 `
  -e SWAGGER_JSON=/spec/openapi.yaml `
  -v "${PWD}/docs:/spec:ro" `
  swaggerapi/swagger-ui
```

Open `http://localhost:18090`. The spec points to
`http://localhost:18080` by default. Browser mutation calls need a valid Kafka
Menu session cookie and `X-KafkaMenu-CSRF`; using Swagger UI from another origin
may also be blocked because Kafka Menu intentionally does not enable broad
CORS. For write testing, serve Swagger from the same trusted origin or use curl
with an explicit cookie jar and CSRF header.

## Validation

Any OpenAPI 3.0 validator can validate the file. A dependency-free repository
test checks YAML structure, unique operations, route coverage and local `$ref`
targets. Run:

```powershell
go test ./internal/doctest
```

## Maintenance Rules

- Add each registered route and method in the same change as the handler.
- Reuse component schemas; do not expose secret fields in a response schema.
- Document capability and readonly requirements in operation descriptions.
- Mark SSE responses as `text/event-stream`.
- Do not add bearer-token security: browser auth uses HttpOnly session cookies.
- Keep examples non-secret and use disposable names.
