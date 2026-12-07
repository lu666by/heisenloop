# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/).

## [0.1.0] - 2026-12-08

First public release.

### Added

- `SimLoop`: a deterministic `asyncio.AbstractEventLoop` with virtual time, seeded
  tie-breaking of simultaneous timers, an optional random scheduler, deadlock detection,
  step and virtual-time limits, and strict handling of unhandled task errors.
- `Simulation`: nodes with incarnations (`kill -9` crash semantics), restarts, GC/VM pauses
  and per-node clock offset and drift; a driver pseudo-node for the test scenario.
- Simulated network: TCP-like streams behind unmodified `asyncio.open_connection` /
  `start_server`, with latency, fragmentation, partitions, clogging, retransmission with
  exponential backoff, connection timeouts, resets on process crash and silence on power
  loss; UDP-like datagrams with loss, duplication and reordering.
- Simulated disk: page cache versus durable contents, directory `fsync`, torn writes on power
  failure, `atomic_write`, process crash versus power loss.
- `Nemesis`: a seeded fault injector (partition, crash, pause, clog, clock).
- `buggify()`: FoundationDB-style two-level fault-injection points.
- `heisenloop.lincheck`: a linearizability checker (Wing & Gong search with Lowe's
  memoization, per-key partitioning, Jepsen `ok`/`fail`/`info` semantics) with
  register, key-value and queue models and readable explanations.
- `explore()`, `check_determinism()`, `@simulate`, the `heisenloop` command line and a
  pytest plugin (`--hl-seeds`, `--hl-seed`, `--hl-report-dir`).
- Self-contained HTML reports with an SVG timeline of nodes, messages and operations.
- Examples: a write-ahead-log key-value store with four durability bugs, and a lease-based
  lock with three locking bugs; benchmarks.
