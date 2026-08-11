# Vendored Dependency Modifications

The `vendor/` directory is generated from `go.mod` and is not a fork of every
dependency it contains. Most files are unchanged upstream sources copied by
`go mod vendor`. This document records every intentional local source change
that must survive a vendor refresh.

## Sarama Baseline

Kafka Menu vendors `github.com/IBM/sarama` version `v1.50.3`, as recorded in
`go.mod` and `vendor/modules.txt`. Two Sarama source files contain intentional
local changes:

- `vendor/github.com/IBM/sarama/admin.go`;
- `vendor/github.com/IBM/sarama/consumer.go`.

No other vendored Sarama source file is intentionally patched.

## UpdateFeatures Partial Results

File: `vendor/github.com/IBM/sarama/admin.go`

The error path in `clusterAdmin.UpdateFeatures` was changed. Upstream Sarama
returns `nil, err` whenever the broker call reports a top-level error. Kafka
Menu instead returns `rsp.Results, err` when a non-nil response accompanies
that error; it still returns `nil, err` when no response exists.

This preserves per-feature results from Kafka `UpdateFeatures` responses. The
application can persist accurate partial outcomes while retaining the
top-level error. It does not turn a failed operation into a success and does
not introduce an automatic retry.

The effective local branch is:

```go
if err != nil {
    if rsp != nil {
        return rsp.Results, err
    }
    return nil, err
}
```

Coverage for the application behavior lives in
`internal/kafka/cluster_feature_transport_test.go` and the cluster-feature
operation tests.

## Consumer Record Metadata

File: `vendor/github.com/IBM/sarama/consumer.go`

Two fields were added to `sarama.ConsumerMessage`:

```go
LogAppendTime bool
Compression   CompressionCodec
```

Both Sarama consumer decoding paths populate the fields:

| Decode path        | `LogAppendTime` source       | `Compression` source |
| ------------------ | ---------------------------- | -------------------- |
| Legacy message set | `msgBlock.Msg.LogAppendTime` | `msgBlock.Msg.Codec` |
| Record batch       | `batch.LogAppendTime`        | `batch.Codec`        |

The patch preserves whether Kafka assigned the timestamp and which compression
codec was used by the containing message set or record batch. Kafka Menu maps
the values into its message read model; it does not expose compressed payload
bytes or change decompression behavior.

Coverage for this mapping lives in `internal/kafka/message_metadata_test.go`
and the message-browser handler tests.

## Refresh Procedure

Running `go mod vendor` can overwrite both patches. When Sarama or another Go
dependency is updated:

1. regenerate `vendor/` from the committed `go.mod` and `go.sum`;
2. determine whether upstream Sarama now provides equivalent behavior;
3. reapply only the still-required changes described above;
4. update this document if the baseline, files or behavior changed;
5. run `gofmt` on patched Go files and `go test ./...`.

Vendored dependencies retain their upstream copyright and license files. The
repository-level GNU GPL v3 license does not replace those upstream notices.
