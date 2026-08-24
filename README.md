<div align="center">
  <img src="https://github.com/mirkobrombin/go-slipstream/blob/main/logo.png?raw=true" height="128"/>
  <h1>go-slipstream v2</h1>
  <p>Embedded append-only storage with transactions, indexing, replication, and integrity checks.</p>
  <p>
    <img src="https://img.shields.io/badge/Go-1.25+-00ADD8?logo=go" alt="Go 1.25+">
    <img src="https://img.shields.io/badge/Foundation-v2.4.0-success" alt="Foundation v2.4.0">
    <img src="https://img.shields.io/badge/license-MIT-blue" alt="MIT">
  </p>
</div>

Slipstream stores values in a checksummed write-ahead log and keeps their
latest positions in a hybrid memory and disk index. It provides atomic
transactions, conditional writes, secondary indexes, compaction, expiration,
compression, Merkle roots, and an optional Raft command path.

It is an embedded library, not a remote database server. One process owns each
WAL directory. Applications provide any network API, leader routing, data
placement, and reconciliation policy.

## Install

```sh
go get github.com/mirkobrombin/go-slipstream/v2@latest
```

Version 2 requires Go 1.25, Foundation v2.4.0, and Warp v2.0.0. The module and
all public packages use the `/v2` import path. See the
[v2 migration guide](docs/v2-migration.md) before updating an existing
application.

## Quick start

```go
package main

import (
    "context"
    "fmt"

    "github.com/mirkobrombin/go-slipstream/v2/pkg/engine"
    "github.com/mirkobrombin/go-slipstream/v2/pkg/wal"
)

func main() {
    manager, err := wal.NewManager("data")
    if err != nil {
        panic(err)
    }
    defer manager.Close()

    db := engine.NewBitcask[string](
        manager,
        func(value string) ([]byte, error) { return []byte(value), nil },
        func(value []byte) (string, error) { return string(value), nil },
    )

    ctx := context.Background()
    if err := db.Put(ctx, "hello", "world", 0); err != nil {
        panic(err)
    }
    value, err := db.Get(ctx, "hello")
    if err != nil {
        panic(err)
    }
    fmt.Println(value)
}
```

## Transactions

A transaction buffers its operations, appends them under one transaction ID,
then writes and syncs a commit marker before publishing the new in-memory
state.

```go
transaction, err := db.Begin()
if err != nil {
    return err
}
if err := transaction.Put(ctx, "balance:A", "90", 0); err != nil {
    return err
}
if err := transaction.Put(ctx, "balance:B", "110", 0); err != nil {
    return err
}
return transaction.Commit(ctx)
```

Conditional writes run against committed state while the engine write lock is
held:

```go
err := db.PutIf(ctx, "account:1", next, 0,
    func(current Account, exists bool) bool {
        return exists && current.Version == expectedVersion
    },
)
```

## Packages

| Package | Purpose |
| --- | --- |
| `pkg/adapter` | Engine wrappers and the Warp store adapter |
| `pkg/bloom` | Bloom filter used to reject missing keys before storage reads |
| `pkg/engine` | Reads, writes, transactions, indexes, recovery, and compaction |
| `pkg/index` | Primary and secondary indexes with memory and disk tiers |
| `pkg/merkle` | Deterministic state root calculation |
| `pkg/raft` | Hashicorp Raft command and storage integration |
| `pkg/sync` | Warp sync bus root gossip and divergence detection |
| `pkg/tx` | Transaction state and errors |
| `pkg/wal` | Checksummed records, segments, process locking, and recovery |

## Storage model

Each write appends a framed WAL record. The active index points to the latest
record for each key. New records carry CRC32C checks for the header and full
payload. Recovery accepts the older unframed format, truncates a torn active
tail, and rejects checksum corruption.

The hybrid index keeps hot entries in memory and spills cold entries to a
sorted disk log when its memory limit is reached. Compaction rewrites only live
values and removes obsolete segments after the replacement state is durable.

On Linux, the WAL attempts `O_DIRECT`. It falls back to buffered I/O when the
filesystem rejects a direct operation.

## Distributed components

The Raft package replicates put and delete commands through Hashicorp Raft.
Callers still provide leader discovery and the external service boundary.

The sync package publishes Merkle roots through a Warp v2 sync bus. It detects
divergence but does not transfer records or reconcile nodes. Warp invalidation
messages do not replicate Slipstream values.

## Benchmarks

The nested examples module compares Slipstream with Badger, bbolt, Redis, and
MongoDB. Remote targets require their respective servers.

```sh
cd examples
./bench/run_benchmarks.sh
```

Run one target directly:

```sh
cd examples
go run ./bench -target slipstream -n 100000 -c 50
```

Recorded numbers depend on disk, filesystem, CPU, and remote service latency.
Use the included benchmark on the deployment hardware before making a storage
choice.

## Documentation

- [Architecture](docs/architecture.md)
- [Transactions and conditional writes](docs/acid.md)
- [Process safety](docs/process-safety.md)
- [Secondary indexes](docs/indexes.md)
- [Compaction and storage options](docs/optimization.md)
- [Distributed state](docs/distributed.md)
- [Raft](docs/raft.md)
- [v2 migration](docs/v2-migration.md)

## License

MIT
