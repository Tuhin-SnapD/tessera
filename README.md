# tessera

A key-value store built on Raft, in Go. Three pieces, each usable on its own:

- **`raft/`** — a consensus core: leader election, log replication, log matching
  and repair, quorum commit, and a `RawNode` interface that hands an
  application the entries and messages it needs to drive the state machine.
- **`kv/storage/`** — a storage interface and a single-node implementation on
  top of badger, with a snapshot reader for consistent scans.
- **`kv/server/`** — a gRPC server that serves the raw key-value API (get, put,
  delete, scan) over that storage, plus a `main` that runs it.

## What is built

| Piece | State |
| --- | --- |
| Raft consensus core | built, and checked by the full election, replication and raw-node test suite |
| Storage engine (single node) | built, badger-backed, with snapshot readers |
| Raw KV gRPC API | built: get, put, delete, scan |
| Server binary | built: one node, one data directory |

## What is not built

Stated plainly, because the gap matters more than the list:

- **Snapshots and log compaction.** The Raft log is never truncated and a
  follower that falls too far behind is not caught up with a snapshot. In a
  long-running cluster the log grows without bound.
- **Multi-node wiring.** The consensus core is complete and tested on its own,
  but the server does not yet drive it: the running process is a single node
  with no peers. Wiring `RawNode` to the server, a peer transport and on-disk
  raft state is the next piece of work.
- **Multi-raft.** One raft group per node, not one per region, so there is no
  sharding or rebalancing.
- **Transactions.** The transactional API (prewrite, commit, rollback, lock
  resolution, MVCC) answers `not implemented in this build` rather than a
  plausible empty result.
- **Coprocessor and scheduler.** Not present.

## Evidence

Run on Go 1.26, linux/amd64.

```
$ go test ./raft/ -run '2A' -count=1
ok  	github.com/Tuhin-SnapD/tessera/raft	0.008s

$ go test ./kv/... -count=1
ok  	github.com/Tuhin-SnapD/tessera/kv/server	7.3s
ok  	github.com/Tuhin-SnapD/tessera/kv/util/engine_util	0.008s

$ go test ./raft/ -run '2A' -count=1 -race
ok  	github.com/Tuhin-SnapD/tessera/raft	1.033s
```

That is 52 consensus tests and 10 raw-API tests, all passing, with the race
detector clean on the consensus core. The tests cover elections under dropped
messages and partitions, a candidate that cannot win stepping back down, log
matching and repair when a follower's log diverges, the commit rule that only
entries from the current term commit by counting replicas, and the `Ready` /
`Advance` contract the application drives.

`go test ./raft/` without the filter also runs the snapshot tests, which fail:
that stage is not built, and the CI job runs exactly the scope claimed above so
the badge means something.

## Run it

```bash
make build
./bin/tessera -addr 127.0.0.1:20160 -path /tmp/tessera
```

The server speaks the raw KV gRPC service. With `grpcurl`:

```bash
grpcurl -plaintext -d '{"cf":"default","key":"aGVsbG8=","value":"d29ybGQ="}' \
  127.0.0.1:20160 tinykvpb.TinyKv/RawPut
grpcurl -plaintext -d '{"cf":"default","key":"aGVsbG8="}' \
  127.0.0.1:20160 tinykvpb.TinyKv/RawGet
```

## How the consensus core works

A follower that hears nothing from a leader campaigns after a randomised
election timeout, votes for itself, and asks its peers for a vote. A node grants
a vote only once per term, and only to a candidate whose log is at least as up
to date as its own, which is what stops a node that missed entries from winning.

A leader appends a no-op on its own term and replicates from the point each
follower is believed to be at. A follower rejects an append whose previous
entry does not match its log, and the leader walks its `Next` index back one
entry at a time until it finds the divergence, so a follower that wrote entries
nobody else saw is repaired rather than trusted.

A leader commits an index once a quorum reports having it, and only if that
entry belongs to the leader's own term; committing an earlier term's entry by
counting replicas is the bug that lets a lost entry reappear. When the commit
index moves the leader broadcasts again, so followers learn the new commit
without waiting for the next heartbeat.

## Licence

Apache-2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE): the generated protocol
buffers, the badger-backed engine helpers and parts of the Raft core are
derived from work by the TiKV and etcd authors, and every file that came from
there keeps its original copyright header.
