# Contributing

Issues are small and labelled on purpose: pick one, say you are taking it, and
open a PR.

## Ground rules

- Every consensus claim needs a test behind it. If you change elections,
  replication or the `Ready()` / `Advance()` contract, the `raft` suite has to
  stay green, and a new claim needs a test that fails without your change.
- `gofmt -l .`, `go vet ./...`, `make build` and `make test` must be clean before
  you open a PR. CI runs the same set plus the race detector on the raft suite.
- The raft suite is filtered to `-run '2A'` on purpose. The snapshot and log
  compaction stage is not built yet, so `go test ./raft/` without the filter runs
  tests that are expected to fail. Leave that filter alone and do not delete the
  tests it excludes.
- A red test is a real regression, not a flake, unless you can show the same
  failure on `main`.
- Keep the README honest. It separates what is wired, what stands alone and what
  is unbuilt, and that table is the first thing a reader checks.

## Build and test

Prerequisites: Go, and a C compiler with `CGO_ENABLED=1`, because a transitive
dependency (`github.com/DataDog/zstd`) needs cgo.

```bash
make build                                   # bin/tessera
make test                                    # raft 2A plus the kv suites
make fmt                                     # fails if any file is not gofmt'd
make vet
go test ./raft/ -run '2A' -count=1 -race     # the race run CI does

./bin/tessera -addr 127.0.0.1:20160 -path /tmp/tessera
```

The console is a second binary: `go build -o bin/tessera-ui ./ui`, then
`./bin/tessera-ui -addr 127.0.0.1:8080 -kv-addr 127.0.0.1:20160`.

## Layout

- `raft/` is the consensus core. `raft.go` holds `Step`, `tick` and the election
  and replication paths, `rawnode.go` the application contract, `log.go` and
  `storage.go` the log and its memory storage. The paper tests are named after
  the section they cover, which is what the `-run '2A'` filter matches.
- `kv/storage/` is the storage abstraction and the single-node Badger
  implementation, `kv/server/` the gRPC raw API, `kv/main.go` the server binary.
- `proto/` is the generated protobuf, `ui/` the console, `docs/` the screenshots
  the README uses.

## A good first issue

Something contained in one function or one file, with the symptom already written
down: a vote granted for the wrong term, a configuration field that is never
validated, a request bound that is missing. The issue should name the file and
what goes wrong, and the fix should come with the test that shows it.
