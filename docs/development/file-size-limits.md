# File Size Limits

The executable source of truth is
`internal/doctest/code_size_test.go`. The test reports files above a review
threshold and fails when a handwritten file exceeds its hard limit.

| File type                  | Review threshold | Hard limit  |
| -------------------------- | ---------------: | ----------: |
| Go production file         |        400 lines |   700 lines |
| Go test file               |        700 lines | 1,000 lines |
| TypeScript production file |        350 lines |   600 lines |
| TypeScript test/smoke file |        700 lines | 1,000 lines |
| CSS file                   |        500 lines |   800 lines |
| Markdown file              |        700 lines | 1,200 lines |

The test skips `.git`, `vendor`, `web/node_modules`, compiled WebUI assets and
migrations. A hard-limit exception must be recorded explicitly in the test with
the reason it cannot yet be split.

Run the check from the repository root:

```sh
go test ./internal/doctest -run TestHandwrittenFileSizes
```
