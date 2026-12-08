# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/).

## [0.2.0] - 2026-12-08

Real web stacks run unmodified inside a simulation.

### Added

- aiohttp servers and clients and httpx clients work inside a simulation without mocks or
  adapters, with keep-alive pooling, partitions, pauses and crashes applying to their
  connections.
- `loop.sock_connect()` for TCP sockets plus `create_connection(sock=...)`: the
  connect-then-hand-over pattern aiohttp uses through aiohappyeyeballs. The real socket is never
  connected; it only names the simulated connection until it is adopted.
- Library shims applied while a run is active: aiohttp's default resolver becomes its
  `ThreadedResolver` (aiodns would send real DNS queries from a C thread), constructing an
  `aiodns.DNSResolver` raises `NotSimulated`, and httpcore's idle-connection check asks the
  simulated socket instead of calling `select()`.
- `examples/http_payments.py`: retries with and without idempotency keys over real HTTP; both
  planted double-charge bugs are found on the first seed, and the reserved-key fix passes 2000
  seeds in CI.

### Fixed

- `getaddrinfo()` and connects accept IDNA-encoded `bytes` host names (anyio and httpx pass them)
  and bracketed IPv6 literals.
- A real thread calling `call_soon_threadsafe()` now fails the run with `NondeterminismError`.
  Before, only the calling thread saw the error; library worker threads usually swallow it, and
  the simulation hung until some timeout fired.
- Cancelling a connect after the handshake completed closes the new connection instead of
  leaking it, as asyncio does.

### Changed

- httpcore asks which async library is running by attempting `import sniffio` for every lock
  and event it creates; without sniffio installed, that failed import scans `sys.path` each
  time. Inside a simulation the answer (asyncio) is now given directly: the payments example
  went from 350 ms to about 45 ms per seed.
- The garbage collection before each run only collects the young generations. The collector
  is off during the run either way; a full collection cost 10 ms per seed once libraries such
  as aiohttp are loaded.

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
