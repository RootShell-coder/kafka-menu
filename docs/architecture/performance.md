# Watcher, cache and performance

## Operational cache decision

Kafka Menu does not require Redis for the current single- or multi-replica
design. PostgreSQL remains the authoritative shared read model for persisted
broker diagnostics. Each authenticated browser session keeps a bounded
in-memory resource snapshot cache for presentation data. Adding Redis would add
another invalidation and security boundary without removing the Kafka or
platform reads that currently dominate latency.

Redis may be reconsidered only after production profiling demonstrates repeated
cross-replica reads that cannot be served by PostgreSQL. It must never contain
sessions, authorization decisions, secrets or Kafka message payloads.

## Session resource cache

The browser cache key contains the selected session cluster, screen and active
workspace view. A snapshot contains an immutable compact signature, monotonically
increasing version, weak ETag and capture time. The active-screen coordinator is
the only subscriber. Cluster/session bootstrap resets the cache; screen changes
cancel obsolete requests without deleting other session-local snapshots.

Intervals are activity-based: 5 seconds for messages, groups, operations,
reassignments and connectors; 15 seconds for metadata/platform workspaces; 30
seconds for governance; and 60 seconds for low-activity screens. Hidden tabs
pause reads and retain a 60-second reschedule point. Screen changes and explicit
refreshes cancel obsolete requests.

Mutation events invalidate the active resource key and perform immediate
read-after-write checks at 0, 1, 3 and 7 seconds. The sequence stops after a
changed snapshot is followed by a stable snapshot. A timeout or resource error
remains local to that resource and the regular watcher retries it.

Compact signatures exclude large message/schema bodies. Unchanged snapshots do
not invoke screen rendering. Topic and consumer-group lists patch existing
keyed rows/cells, while message lists use the bounded virtual window. Editors,
navigation and the application root are not re-created by watcher ticks.

## Bounded client diagnostics

Browser diagnostic counters are exposed as `data-*` values on the document
root for smoke tests and support capture. They contain only allow-listed resource
categories, counts and durations:

- last and p95 request latency over at most 64 samples per category;
- HTTP request and application resource error counts;
- watcher delta and dropped-stream counts;
- cache hit, miss, delta, version and weak ETag;
- last watcher render duration.

URLs after the first API resource segment, principals, object names, query text,
payloads and secrets are never recorded. These counters are session-local and
are not a replacement for infrastructure metrics.

## Scale evidence

The reproducible high-cardinality contract test is:

```bash
/usr/local/go/bin/go test ./internal/httpapi \
  -run TestStage26HighCardinalityListsStayPagedAndBounded -count=1 -v
```

It generates 10,000 topics, 5,000 consumer groups, 10,000 Schema Registry
subjects and 1,000 Kafka Connect connectors. Every response remains a 25-row
server page; the combined test has a five-second and 256 MiB allocation ceiling.
`TestIdentityPrincipalDirectorySupportsFiveHundredUsersAndRoleProfileSearch`
covers the 500-user directory and role/profile lookup.

`message-read-controls-fixture.mjs` verifies that a 250-record result renders
fewer than 100 message rows through virtualization. `internal/ksqldb/query_test.go`
proves that pull and push query readers close the upstream response at row/byte
limits; `ksqldb-query-result-fixture.mjs` verifies pause, resume, stop and bounded
stream completion in WebUI. Full Docker smoke executes these browser fixtures.
