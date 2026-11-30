# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0] - 2026-11-30

The first release: a five-node, linearizable key-value store on Raft, with
the simulator, checker, chaos harness and benchmarks that back its claims.
Bugs found and fixed on the way are in the [bug log](docs/src/bugs.md).

### Consensus (`raft-core`)

- A deterministic Raft state machine that performs no I/O: the caller drives
  it with `tick`, `step`, `propose`, `read_index` and `compact`, and carries
  out each `Ready` (ADR 0002).
- Leader election with randomized timeouts from a seeded generator and the
  election restriction (Raft §5.2, §5.4.1).
- Log replication with the consistency check, suffix replacement, fast
  backtracking by term, the commit rule for the current term (§5.3, §5.4.2)
  and a no-op entry on election.
- Linearizable reads with ReadIndex (dissertation §6.4); concurrent reads
  share confirmation rounds (ADR 0003).
- Log compaction and `InstallSnapshot` (§7): snapshots keep a configurable
  tail of entries and are sent in chunks, stop-and-wait.
- Batched replication: while an append to a follower waits for its answer,
  new entries wait with it; appends are limited by entry count and bytes. A
  leader's replication messages may go out before its own fsync
  (dissertation §10.2.1).

### Storage (`storage`)

- A write-ahead log in checksummed, size-limited segment files, an
  atomically replaced hard state file and snapshot file.
- Crash recovery that cuts off a torn tail but refuses to start on any other
  damage, and finishes a snapshot installation that a crash interrupted.
- All file access goes through a `Disk` trait, with a real implementation
  (`F_FULLFSYNC` on macOS) and a simulated one that loses unsynced data on a
  crash.

### Key-value state machine (`kv`)

- Put, get, delete and compare-and-swap, with key and value size limits.
- Client sessions that deduplicate retried requests, expired
  deterministically by leader timestamps (ADR 0004).
- Snapshots that include the session table, serialized from a cheap clone
  of persistent maps (ADR 0006).

### Network, server and clients

- gRPC services generated from `/proto`, with a vendored `protoc`: Raft
  messages as one ordered stream per peer (ADR 0005), and a client API with
  typed errors and leader hints.
- `server`: runs a node from a TOML file. One task drives Raft and persists
  each round with one fsync; snapshots are serialized on a blocking thread.
  A node refuses to start without its data directory unless `--init` is
  given. Peers may name a separate address for clients.
- `client`: a client library with leader discovery, retries with the same
  sequence number, backoff and a deadline.
- `raft-kv`: `server`, `get`, `put`, `del`, `cas`, `status`, `bench`,
  `chaos` and `dashboard`.

### Verification

- `sim`: a deterministic, seed-driven cluster simulator with message loss,
  duplication, delays, partitions, leader isolation, crashes (also in the
  middle of a write), pauses, snapshots and batching. It checks Raft's
  safety properties on every tick, convergence after healing, and the
  linearizability of every client history.
- A linearizability checker (Wing and Gong with Lowe's memoization) that
  checks key-value histories one key at a time and handles unknown
  outcomes.
- `chaos`: a fault-injection harness for real processes: SIGKILL, SIGSTOP
  and network partitions through per-link TCP proxies, often aimed at the
  leader, with the same checker on the recorded histories.
- Mutation tests (`scripts/sim-mutations.sh`, `scripts/chaos-mutations.sh`)
  that inject known bugs and check that they are caught.
- A nightly workflow with 10,000 new simulation seeds and the mutation
  tests.

### Benchmarks and observability

- `bench`: a closed-loop load generator with HDR histograms and JSON
  reports; `scripts/bench.sh` runs each scenario against a fresh cluster
  and records a per-machine history; `scripts/fsync-probe.py` measures sync
  latency.
- Benchmark graphs and nightly badges rendered by CI and published with the
  documentation site.
- Prometheus metrics at `GET /metrics`: term, role, commit and apply index,
  elections, replication lag, batch sizes, fsync and request latency.
- `raft-kv dashboard`: a live view of every node, with a timeline of leader
  changes.

### Operations and documentation

- `scripts/cluster.sh` for a local five-node cluster, and a Docker Compose
  setup that CI smoke-tests.
- A documentation site with the specification, design overview,
  architecture decision records, testing methodology, benchmarks, bug log
  and API reference.
- CI for formatting, Clippy, tests, the dependency audit and the
  documentation.

[Unreleased]: https://github.com/PhiMaii/raft-kv/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/PhiMaii/raft-kv/releases/tag/v0.1.0
