<div align="center">

# tessera

**A Go key-value store built on a standalone Raft consensus core, Badger storage, gRPC, and an interactive inspection console.**

[![CI](https://github.com/Tuhin-SnapD/tessera/actions/workflows/ci.yml/badge.svg)](https://github.com/Tuhin-SnapD/tessera/actions/workflows/ci.yml)
[![Go](https://img.shields.io/badge/Go-1.13%2B%20(tested%201.25%20%26%201.26)-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![gRPC](https://img.shields.io/badge/API-gRPC%20%2F%20Protobuf-244C5A?logo=grpc&logoColor=white)](proto/proto/tinykvpb.proto)
[![Storage](https://img.shields.io/badge/Storage-Badger%20v1.5.1-E55B13)](https://github.com/Connor1996/badger)
[![License](https://img.shields.io/badge/License-Apache--2.0-blue.svg)](LICENSE)

[Overview](#overview) · [Interactive Console](#interactive-console) · [Architecture](#architecture) · [Quick Start](#quick-start) · [gRPC API](#grpc-api-surface) · [Verification](#verification) · [Roadmap](#current-boundaries--roadmap)

<br />

<img src="docs/screenshots/raft-console.png" alt="tessera Raft Consensus Console showing a live 5-node raft.RawNode cluster, leader N5 progress tracking, and applied state machine" width="100%" />

<sub><em>The <strong>tessera</strong> console driving a live 5-node cluster of real <code>raft.RawNode</code> instances (Leader N5, Term 4, full <code>raft.Prs</code> replication progress, and applied KV state machine) alongside the connected gRPC server.</em></sub>

</div>

---

## Overview

**tessera** is composed of four modular Go packages, each clean and usable on its own:

| Package | Responsibility |
| --- | --- |
| **`raft/`** | Consensus state machine core: randomized leader election, single vote per term, up-to-date log check, leader no-op append, one-by-one `Next` rollback repair, current-term-only quorum commit, and the `Ready()` / `Advance()` application contract. |
| **`kv/storage/`** | Storage abstraction and single-node Badger implementation (`StandAloneStorage`) supporting column families (`default`, `write`, `lock`), atomic `WriteBatch` writes, and consistent snapshot transaction readers. |
| **`kv/server/`** | gRPC server implementing `tinykvpb.TinyKvServer` (`RawGet`, `RawPut`, `RawDelete`, `RawScan`), explicitly returning `ErrNotImplemented` for unbuilt endpoints, plus the `kv/main.go` server binary. |
| **`ui/`** | Zero-CDN, zero-extra-dependency Go web console (`tessera-ui`) that connects directly to the live gRPC server **and** drives real in-process `raft.RawNode` clusters over an inspectable virtual network. |

---

## Interactive Console

Launch `tessera-ui` alongside the gRPC server to inspect both the **live persisted KV store** and the **real Raft consensus core** in real time:

- **Raft Consensus Tab** *(shown above)* — Hosts 3 or 5 real `raft.RawNode` instances backed by `raft.MemoryStorage` (explicitly labeled as using an in-process virtual network because `kv/main.go` is currently single-node). Click nodes to inspect `Term`/`Vote`/`Lead`/`Commit`/`Applied`/`raft.Prs` and the applied KV state machine, click links to cut or restore partitions, step tick-by-tick or message-by-message, inspect raw `Ready()` / `Advance()` records, run one-click scenarios (**Split Brain**, **Crash Leader**, **Packet Loss**, **Heal All**), and optionally mirror committed `PUT`/`DEL` entries to the live Badger server.
- **Live KV Store Tab** *(shown below)* — Full gRPC workbench for `RawPut`, `RawGet`, `RawDelete`, and `RawScan` across `default`, `write`, and `lock` column families with UTF-8/Hex/Base64 encoding, raw Badger prefixed key display (`{cf}_{key}`), sample seeding, JSON export, live RPC latency trace, auto-generated `grpcurl` commands, and an **API Boundary Explorer** that probes every RPC on the live server.
- **Architecture & Scope Tab** — Live diagram and honest breakdown of wired, standalone, and unbuilt components.

<div align="center">
  <img src="docs/screenshots/kv-workbench.png" alt="tessera Live KV Store workbench connected via gRPC to Badger with keyspace table, grpcurl generator, and API Boundary Explorer" width="100%" />
  <sub><em>The <strong>Live KV Store</strong> workbench talking over gRPC to <code>127.0.0.1:20160</code>: column-family CRUD, raw Badger key prefixes (<code>default_*</code>), generated <code>grpcurl</code> commands, and live <code>ErrNotImplemented</code> boundary probes.</em></sub>
</div>

---

## Architecture

The diagram below distinguishes the **live persisted path** running in `bin/tessera`, the **standalone consensus core** driven by the test suite and UI simulator, and the pieces not yet wired or implemented:

```mermaid
flowchart LR
  subgraph live["Live Persisted Path (running now)"]
    direction LR
    UI["Web Console\n(ui/)"] -- "HTTP / JSON" --> GRPC["kv/server\nTinyKv gRPC API"]
    CLI["grpcurl / gRPC Client"] -- "gRPC" --> GRPC
    GRPC --> STORE["StandAloneStorage\ndefault · write · lock"]
    STORE --> BADGER["Badger v1.5.1\nSnapshot Txn · WriteBatch"]
  end

  subgraph core["Consensus Core (built & tested · standalone)"]
    direction LR
    RN["raft.RawNode × N\nReady() / Advance()"] --> VNET["Virtual Network\nPartitions · Drops"]
    VNET --> MS["MemoryStorage\nHardState & Log"]
  end

  MS -. "not wired yet" .-> STORE
```

### Build Matrix

| Component | Status | Notes |
| --- | --- | --- |
| Raft consensus core (`raft/`) | Built & verified | Elections, replication, log matching/repair, quorum commit, `RawNode` contract |
| Single-node storage (`kv/storage/`) | Built & verified | Badger-backed, `default`/`write`/`lock` CFs, consistent snapshot readers |
| Raw KV gRPC API (`kv/server/`) | Built & verified | `RawGet`, `RawPut`, `RawDelete`, `RawScan` |
| Server binary (`bin/tessera`) | Built & verified | One node, one local Badger directory |
| Interactive Web Console (`ui/`) | Built & verified | Live gRPC workbench + real in-process `raft.RawNode` simulator |
| Snapshots & log compaction | Not built | Log is never truncated; snapshot tests outside `-run '2A'` fail |
| Multi-node server wiring | Not built | No peer Raft transport or on-disk Raft Badger engine in `kv/main.go` |
| Multi-raft & scheduler | Not built | Single group only; no sharding or rebalancing |
| Transactions / MVCC & Coprocessor | Not built | Explicitly respond `not implemented in this build` |

---

## Quick Start

### Prerequisites

- **Go** (`go.mod` targets `1.13`; verified on Go `1.25.3` on Windows and Go `1.26` on Linux)
- **C compiler (`gcc` / MinGW / clang)** with `CGO_ENABLED=1` — required by transitive dependency `github.com/DataDog/zstd@v1.4.1`

### 1. Build & Run the gRPC Server

**Linux / macOS:**

```bash
make build
./bin/tessera -addr 127.0.0.1:20160 -path /tmp/tessera
```

**Windows (PowerShell):**

```powershell
$gcc = (Get-Command gcc).Source
$env:CGO_ENABLED = "1"
$env:CC = $gcc
$env:PATH = "$(Split-Path -Parent $gcc);$env:PATH"

New-Item -ItemType Directory -Force -Path bin | Out-Null
go build -o bin/tessera.exe ./kv
.\bin\tessera.exe -addr 127.0.0.1:20160 -path "$env:LOCALAPPDATA\tessera\data"
```

> **Tip:** On Windows, store Badger data outside OneDrive or other cloud-synced folders to avoid WAL/mmap file-locking conflicts.

### 2. Build & Run the Web Console

In a second terminal:

**Linux / macOS:**

```bash
go build -o bin/tessera-ui ./ui
./bin/tessera-ui -addr 127.0.0.1:8080 -kv-addr 127.0.0.1:20160
```

**Windows (PowerShell):**

```powershell
$gcc = (Get-Command gcc).Source
$env:CGO_ENABLED = "1"
$env:CC = $gcc
$env:PATH = "$(Split-Path -Parent $gcc);$env:PATH"

go build -o bin/tessera-ui.exe ./ui
.\bin\tessera-ui.exe -addr 127.0.0.1:8080 -kv-addr 127.0.0.1:20160
```

Open **`http://127.0.0.1:8080`** in your browser.

### 3. CLI Usage with `grpcurl`

```bash
# Write "hello" = "world" into the default column family (base64 encoded)
grpcurl -plaintext -d '{"cf":"default","key":"aGVsbG8=","value":"d29ybGQ="}' \
  127.0.0.1:20160 tinykvpb.TinyKv/RawPut

# Read it back
grpcurl -plaintext -d '{"cf":"default","key":"aGVsbG8="}' \
  127.0.0.1:20160 tinykvpb.TinyKv/RawGet

# Scan keys from the beginning of the CF
grpcurl -plaintext -d '{"cf":"default","start_key":"","limit":100}' \
  127.0.0.1:20160 tinykvpb.TinyKv/RawScan

# Delete the key
grpcurl -plaintext -d '{"cf":"default","key":"aGVsbG8="}' \
  127.0.0.1:20160 tinykvpb.TinyKv/RawDelete
```

### Flags

| Binary | Flag | Default | Description |
| --- | --- | --- | --- |
| `tessera` | `-addr` | `127.0.0.1:20160` | TCP address for the gRPC server |
| `tessera` | `-path` | `/tmp/tessera` | Badger data directory |
| `tessera` | `-loglevel` | `info` | Log level (`debug`, `info`, `warn`, `error`) |
| `tessera-ui` | `-addr` | `127.0.0.1:8080` | HTTP address for the web console |
| `tessera-ui` | `-kv-addr` | `127.0.0.1:20160` | Target `tessera` gRPC server address |
| `tessera-ui` | `-static` | auto-detected | Path to `ui/static` assets |

---

## gRPC API Surface

Every RPC on `tinykvpb.TinyKvServer` responds cleanly and unambiguously:

| RPC | Category | Status | Behavior |
| --- | --- | --- | --- |
| `RawGet` | Raw KV | Implemented | Reads key from CF via snapshot transaction; returns `not_found=true` when absent |
| `RawPut` | Raw KV | Implemented | Writes `{cf}_{key}` → value via atomic `WriteBatch` |
| `RawDelete` | Raw KV | Implemented | Deletes `{cf}_{key}` via atomic `WriteBatch` |
| `RawScan` | Raw KV | Implemented | Ordered scan from `start_key` up to `limit` within a single CF snapshot |
| `KvGet`, `KvScan`, `KvPrewrite`, `KvCommit`, `KvCheckTxnStatus`, `KvBatchRollback`, `KvResolveLock` | Transactions | Stub | Returns `ErrNotImplemented` (`not implemented in this build`) |
| `Raft`, `Snapshot` | Raft Streams | Stub | Returns `ErrNotImplemented` (`not implemented in this build`) |
| `Coprocessor` | Coprocessor | Stub | Returns `ErrNotImplemented` (`not implemented in this build`) |

---

## How the Consensus Core Works

1. **Leader Election** — A follower that hears nothing from a leader before its randomized election timeout campaigns, increments its term, votes for itself, and broadcasts `MsgRequestVote`. Peers grant at most one vote per term and only to candidates whose log is at least as up to date as their own.
2. **Replication & Log Repair** — Upon election, a leader appends a no-op entry in its own term and sends `MsgAppend` starting at each follower's `Next` index. Followers reject mismatches on `prevLogIndex`/`prevLogTerm`, and the leader decrements `Next` step-by-step until the logs converge—repairing divergent follower tails rather than trusting them.
3. **Commit Rule** — A leader advances `committed` only once a quorum acknowledges an index **from the leader's current term** (never by counting replicas of an older term). When `committed` moves, the leader immediately broadcasts again so followers apply without waiting for the next heartbeat.
4. **`Ready()` / `Advance()` Contract** — State transitions surface volatile `SoftState`, durable `HardState`, unstable `Entries`, `CommittedEntries`, and outbound `Messages` through `RawNode.Ready()`. The host persists and transmits them, then calls `RawNode.Advance(rd)` to acknowledge progress.

---

## Verification

Verified on both **Linux (Go 1.26)** in CI and **Windows/amd64 (Go 1.25.3)**:

```bash
go vet ./...
go test ./raft/ -run '2A' -count=1
go test ./raft/ -run '2A' -count=1 -race
go test ./kv/... -count=1
```

Latest verified results (Windows/amd64, Go 1.25.3, `CGO_ENABLED=1`):

```text
go vet ./...                            exit 0
go test ./raft/ -run '2A' -count=1      ok  github.com/Tuhin-SnapD/tessera/raft   0.857s
go test ./raft/ -run '2A' -count=1 -race ok github.com/Tuhin-SnapD/tessera/raft   1.755s
go test ./kv/server -count=1 -v         ok  github.com/Tuhin-SnapD/tessera/kv/server 9.430s (10/10 pass)
go test ./kv/util/engine_util -count=1  ok  github.com/Tuhin-SnapD/tessera/kv/util/engine_util 0.625s
go vet ./ui/... && go build ./ui        exit 0
```

> **Scope note:** Running `go test ./raft/` without `-run '2A'` also runs the snapshot test stage, which is intentionally excluded in [`.github/workflows/ci.yml`](.github/workflows/ci.yml) because snapshots and log compaction are not built yet.

> **Windows test note:** `kv/server/server_test.go` now isolates each test in its own temp directory and closes the reader in `Get`. Upstream `Connor1996/badger@v1.5.1-0.20220222053432-2d2cbf472c77` defers `guard.Done()` past `resourceManager.SignalAndWait()` inside `DB.Close()`, which can leave a compacted SST file open until the test process exits on Windows.

---

## Repository Layout

```text
tessera/
├── .github/workflows/ci.yml   # CI: gofmt, vet, build, Raft 2A, KV tests, race detector
├── docs/screenshots/          # Populated UI screenshots used in this README
├── kv/
│   ├── main.go                # Single-node gRPC server entrypoint
│   ├── config/                # Default and test configuration structs
│   ├── server/                # TinyKvServer raw API handlers, stubs, and tests
│   ├── storage/               # Storage interface + Badger StandAloneStorage
│   └── util/                  # Badger WriteBatch, CF iterators, codec, worker helpers
├── log/                       # Structured logger
├── proto/                     # Protobuf definitions & pre-generated Go/gRPC stubs
├── raft/                      # Consensus core, RaftLog, MemoryStorage, RawNode, tests
├── ui/
│   ├── main.go                # HTTP/JSON server for the interactive web console
│   ├── kv_client.go           # Live gRPC client, RPC trace log, and boundary probes
│   ├── raft_sim.go            # In-process multi-node driver around real raft.RawNode
│   └── static/                # Zero-CDN HTML/CSS/JS frontend
├── Makefile                   # build, test, fmt, vet, run, clean targets
├── LICENSE                    # Apache-2.0
└── NOTICE                     # Upstream TiKV / etcd copyright notices
```

---

## Current Boundaries & Roadmap

Stated plainly so the gap stays visible:

1. **Snapshots & log compaction** — Truncate compacted Raft logs and catch up lagging followers via `MsgSnapshot`.
2. **Multi-node server wiring** — Connect `RawNode` to `kv/server`, add an on-disk Raft Badger engine, and implement the streaming `Raft` / `Snapshot` peer transport.
3. **Multi-raft & scheduling** — Split keyspace into regions with per-region Raft groups and rebalancing.
4. **Transactions (Percolator / MVCC)** — Implement `KvGet`, `KvScan`, `KvPrewrite`, `KvCommit`, `KvCheckTxnStatus`, `KvBatchRollback`, and `KvResolveLock`.
5. **Coprocessor** — Push down read/aggregation expressions to the storage nodes.

---

## License

Apache-2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE). Generated protobuf stubs, Badger engine helpers, and parts of the Raft core are derived from work by the TiKV and etcd authors; every derived file retains its original copyright header.
