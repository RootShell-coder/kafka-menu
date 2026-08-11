# Release Code Decomposition Review

This review applies the thresholds from
[file-size-limits.md](file-size-limits.md) to every handwritten file changed by
the changes included in the release. Generated web assets, migrations and the
append-only plan archive are excluded by the documented policy.

## Completed splits

| Previous shared file            | Result                                                                                                                                                                                     |
| ------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `internal/httpapi/responses.go` | Reduced to 289 lines. Broker DTOs moved to `responses_brokers.go` (159); consumer-group DTOs moved to `responses_consumer_groups.go` (90).                                                 |
| `internal/kafka/types.go`       | Reduced to 400 lines. Broker compatibility, metrics and feature contracts moved to `types_brokers.go` (105).                                                                               |
| `web/src/app/main.ts`           | Reduced to 333 lines. Bootstrap binding moved to `application-bootstrap.ts` (40), and window event orchestration to `application-event-bindings.ts` (187).                                 |
| `web/src/api/client.ts`         | Reduced to 345 lines. Consumer-group transport moved to `consumer-group-client.ts` (53), bootstrap transport to `bootstrap-client.ts` (10), and shared pagination to `pagination.ts` (21). |
| `web/src/app/dom.ts`            | Reduced to 343 lines. Saved-view, consumer-group and cluster-feature element groups moved to focused registries of 16, 22 and 16 lines.                                                    |

All resulting production files are at or below their review thresholds and
well below hard limits. TypeScript production build, the full Go suite,
`go vet ./...`, repository code-size tests and `git diff --check` pass after
these moves.

## Reviewed test orchestrator

`web/scripts/webui-smoke.mjs` is 965 lines: above the 700-line review threshold
but below the 1,000-line hard limit. It is the report/sequence orchestrator and
delegates domain behavior to focused fixture modules. Restart signaling and
OIDC session restoration are isolated in `restart-barrier.mjs` and
`oidc-smoke-session.mjs`; Kafka and core mutations remain in their domain
fixtures. Any future scenario must be implemented in a separate domain fixture;
the orchestrator must not cross the hard limit.
