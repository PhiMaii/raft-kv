# raft-kv

[![CI](https://github.com/PhiMaii/raft-kv/actions/workflows/ci.yml/badge.svg)](https://github.com/PhiMaii/raft-kv/actions/workflows/ci.yml)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)
[![Docs](https://img.shields.io/badge/docs-phimaii.github.io%2Fraft--kv-informational.svg)](https://phimaii.github.io/raft-kv/)
[![Nightly simulation](https://img.shields.io/endpoint?url=https://phimaii.github.io/raft-kv/graphs/badges/simulation.json)](https://github.com/PhiMaii/raft-kv/actions/workflows/sim-nightly.yml)
[![Injected bugs caught](https://img.shields.io/endpoint?url=https://phimaii.github.io/raft-kv/graphs/badges/mutations.json)](https://github.com/PhiMaii/raft-kv/actions/workflows/sim-nightly.yml)

A replicated, linearizable key-value store built from scratch on the
[Raft](https://raft.github.io/) consensus algorithm, written in Rust.

The goal is a system small enough to understand end to end, but correct under
real failures, with evidence for that correctness that anyone can reproduce
from this repository: deterministic simulation testing, a linearizability
checker, and a real-process fault-injection harness.

> **Status: v0.1.0.** Everything the [specification](docs/src/spec.md)
> lists for the first version is in: elections, replication, ReadIndex
> reads, snapshots, batching, client sessions, metrics, and the simulator,
> checker, chaos harness and benchmarks that back the claims below. What it
> deliberately leaves out is listed under [Limitations](#limitations).

## Guarantees

- **Linearizable.** Every read sees the latest committed write, even during a
  leader change. Writes go through the Raft log; reads use ReadIndex.
- **No lost acknowledged writes.** An acknowledged write survives as long as a
  majority of nodes (3 of 5) keep their disks. Up to 2 nodes can crash,
  restart or lose their network at any time. If 3 or more are down, the cluster
  stops accepting writes until enough nodes come back, instead of losing data.
- **Not covered:** Byzantine faults, a majority of nodes losing their disks,
  and wide-area deployments.

## Evidence

Every claim comes with the command that reproduces it.

| Claim | Result | Reproduce |
|---|---|---|
| Raft's safety properties and linearizability hold in simulation | 10,000 new seeds every night, 0 failures (badge above) | `cargo run -p sim --release -- --seeds 10000` |
| The simulator catches real bugs | 11 of 11 injected Raft, storage, ReadIndex, snapshot and session bugs caught over 1,000 seeds | `scripts/sim-mutations.sh 1000` |
| Real processes stay linearizable under faults | 20 runs, 133,639 operations, 552 kills, pauses and partitions, 0 violations | `target/release/raft-kv chaos --runs 20 --seed 100` |
| The chaos harness catches real bugs | 3 of 3 injected bugs caught | `scripts/chaos-mutations.sh` |
| The tests find bugs before users do | 5 bugs found and fixed, each with a regression test | [bug log](docs/src/bugs.md) |
| Performance | see [Results](#results) | `scripts/bench.sh record v0.1.0` |

## Architecture

```mermaid
flowchart LR
    C[Client] -- "put(k, v)" --> L[Leader]
    L -- "1. append + fsync" --> WAL[(WAL)]
    L -- "2. AppendEntries" --> F1[Follower]
    L -- "2. AppendEntries" --> F2[Follower]
    L -- "2. AppendEntries" --> F3[Follower]
    L -- "2. AppendEntries" --> F4[Follower]
    F1 -- ack --> L
    F2 -- ack --> L
    L -- "3. majority acked: commit + apply" --> SM[KV state machine]
    SM -- result --> C
```

The core design rule: the Raft state machine (`raft-core`) is deterministic
and performs no I/O. Time, randomness, networking and disk access are injected
from outside. This makes the whole cluster testable in a single-process,
seed-driven simulator.

## Quickstart

You need Rust 1.88 or later ([rustup](https://rustup.rs)); everything
else, including the Protocol Buffers compiler, comes with the build. Start
a five-node cluster on ports 7001–7005:

```sh
scripts/cluster.sh start
```

Then talk to it. The client finds the leader on its own:

```sh
target/release/raft-kv put greeting hello
target/release/raft-kv get greeting                         # hello
target/release/raft-kv cas greeting hi --expected hello     # swapped
target/release/raft-kv del greeting
scripts/cluster.sh status                                   # role, term, log progress per node
```

Crash the leader and watch the cluster carry on:

```sh
scripts/cluster.sh kill 3      # SIGKILL node 3, say it is the leader
scripts/cluster.sh status      # the others elect a new leader
target/release/raft-kv get greeting
scripts/cluster.sh start 3     # node 3 recovers from disk and catches up
scripts/cluster.sh clean       # stop everything and delete the data
```

To watch it happen, keep a live view open in a browser while you kill
nodes; it lists every leader change as it happens:

```sh
scripts/cluster.sh dashboard   # http://127.0.0.1:8080
```

Each node also serves Prometheus metrics: term, role, commit and apply
index, elections, replication lag per follower, batch sizes, fsync and
request latency, at `http://127.0.0.1:9101/metrics` … `9105`.

Logs are in `data/logs/`, data in `data/node1` … `data/node5`.

### With Docker

```sh
docker compose up -d --build
docker compose exec node1 raft-kv put greeting hello
docker compose exec node1 raft-kv status
docker compose kill node2 && docker compose start node2
docker compose down -v
```

Client commands run inside a container because the nodes know each other
by their Compose host names. `scripts/docker-smoke-test.sh` runs the same
steps as an automated check (CI runs it too).

## Testing

The main correctness tool is a deterministic simulator: whole clusters run
in one process under message loss, reordering, partitions, crashes and
pauses, all driven by one seed, while Raft's safety properties are checked
on every tick. Any failing seed reproduces exactly.

```sh
cargo test --workspace                            # unit, cluster and simulation tests
cargo run -p sim --release -- --seeds 10000       # 10,000 simulation seeds
scripts/sim-mutations.sh                          # does the simulator catch injected bugs?
target/release/raft-kv chaos --runs 20            # real processes: kill -9, pauses, partitions
```

See [Testing methodology](docs/src/testing.md) for the fault model, the
invariants, and how the simulator and the chaos harness were checked
against known bugs.

## Results

Three nodes on one laptop (Apple M3, internal SSD, real `F_FULLFSYNC`),
32 closed-loop clients, 100-byte values. Each number is the median of three
runs, recorded for v0.1.0 (commit `272641d`):

| Workload | Throughput | p50 | p99 |
|---|---|---|---|
| Writes only | 1,457 ops/s | 21.5 ms | 37.1 ms |
| 95 % reads (ReadIndex) | 3,727 ops/s | 7.6 ms (reads) | 22.4 ms (reads) |
| 95 % reads through the log | 1,513 ops/s | 20.8 ms (reads) | 36.5 ms (reads) |
| Writes, 128 clients | 6,204 ops/s | 20.5 ms | 32.1 ms |

All three nodes share one SSD, and syncs from different processes queue
behind each other, so these numbers say more about the laptop's disk than
about a deployed cluster. [Benchmarks](docs/src/benchmarks.md) has every
scenario, the analysis, and the exact commands to reproduce them:
`scripts/bench.sh record LABEL` for these medians, `scripts/bench.sh matrix`
for single runs.

Every milestone is measured again the same way (three runs each, the
median kept) and recorded in `bench/history/`. The site renders that
history on every push:

[![Throughput per milestone](https://phimaii.github.io/raft-kv/graphs/apple-m3-16gib-macos/throughput.svg)](https://phimaii.github.io/raft-kv/graphs/apple-m3-16gib-macos/throughput.svg)

[![A/B comparisons](https://phimaii.github.io/raft-kv/graphs/apple-m3-16gib-macos/comparisons.svg)](https://phimaii.github.io/raft-kv/graphs/apple-m3-16gib-macos/comparisons.svg)

## Limitations

- **Fixed membership.** The cluster's members are set in the configuration;
  adding or replacing a node needs membership changes, which are not
  implemented. A node that lost its disk must therefore not rejoin.
- **No PreVote or CheckQuorum.** A node returning from a partition can
  force a needless election, and a leader cut off from the majority keeps
  believing it leads (ReadIndex keeps its reads correct regardless).
- **No TLS or authentication** between nodes or for clients.
- **Benchmarks come from one laptop**, with every node on the same SSD.
  Numbers on separate Linux machines are still to come.

These are listed with others as future work in
[section 5 of the specification](docs/src/spec.md#5-future-features).

## Documentation

The [documentation site](https://phimaii.github.io/raft-kv/) has the
specification, the design, the testing methodology, the architecture
decision records, the bug log, and the [API reference](https://phimaii.github.io/raft-kv/api/raft_core/).

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.
