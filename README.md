# heisenloop

**Deterministic simulation testing for Python asyncio.**

Run your real asyncio code — servers, clients, retries, timeouts — inside a seeded world
with virtual time, a faulty network, crashing machines, lossy disks and lying clocks.
Every run is a pure function of one integer. A race that shows up once in a million runs in
production shows up on *the same seed, every time* here: Heisenbugs become Bohrbugs.

[![CI](https://github.com/lu666by/heisenloop/actions/workflows/ci.yml/badge.svg)](https://github.com/lu666by/heisenloop/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/heisenloop)](https://pypi.org/project/heisenloop/)
![Python 3.11–3.14](https://img.shields.io/badge/python-3.11%20%E2%80%93%203.14-3776ab)
![Zero dependencies](https://img.shields.io/badge/dependencies-0-success)
[![MIT](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

English | [简体中文](README.zh-CN.md) | [Design notes](docs/design.md)

<p align="center">
  <img src="docs/img/wal-unsynced-recovery.svg" alt="Timeline of a failing seed: a database node crashing and restarting while three clients read and write" width="100%">
</p>
<p align="center"><sub>
Seed 280 of <a href="examples/wal_kv.py"><code>examples/wal_kv.py</code></a>: process crashes (red ✕), restarts (▲),
the node down (grey), client operations (green: ok, amber: outcome unknown) — and the read that
proves an acknowledged state was lost (red outline).
</sub></p>

## Why

Concurrent and distributed code breaks in the gaps between events: a crash between `write()`
and `fsync()`, a GC pause while holding a lease, a reply that lands after the timeout fired.
Those interleavings are rare, so unit tests miss them, production finds them, and nobody can
reproduce them afterwards.

FoundationDB's answer was to run the whole system inside a deterministic simulator, inject
faults, explore millions of interleavings, and attach a seed to every failure that replays it
exactly. TigerBeetle, Antithesis, madsim and turmoil carried the idea to other ecosystems.
**heisenloop brings it to asyncio — without changing the code under test.**
`asyncio.open_connection`, `start_server`, `wait_for`, `TaskGroup`, `time.monotonic()`,
`uuid.uuid4()` all work unmodified inside the simulation.

## Quick start

```bash
pip install heisenloop
```

```python
# test_bank.py
import asyncio
import heisenloop


@heisenloop.simulate(seeds=500)
async def test_transfers_never_overdraw(sim):
    balance = {"alice": 100, "bob": 0}

    async def transfer(src, dst, amount):
        await asyncio.sleep(sim.random.uniform(0, 1))        # the request arrives
        if balance[src] >= amount:                           # check...
            await asyncio.sleep(sim.random.uniform(0, 0.02))  # ...ask the ledger...
            balance[src] -= amount                           # ...act
            balance[dst] += amount

    await asyncio.gather(transfer("alice", "bob", 80), transfer("alice", "bob", 80))
    assert balance["alice"] >= 0, balance
```

```text
$ pytest test_bank.py
E   AssertionError: {'alice': -60, 'bob': 160}
E   [heisenloop] failed on seed 13 (14 of 500 seed(s) tried)
E   [heisenloop] replay: pytest 'test_bank.py::test_transfers_never_overdraw' --hl-seed 13
E   [heisenloop] report: .heisenloop/test_transfers_never_overdraw-seed13.html
E   [heisenloop] determinism: replay reproduced the failure exactly
```

The 500 seeds simulate minutes of activity and take a fraction of a second, because time is
virtual: `asyncio.sleep(3600)` returns instantly, at exactly t = 3600.

## Testing a real system

A *scenario* builds a little world — nodes running your servers, clients, an adversary — and
checks what the clients observed:

```python
import asyncio
import heisenloop
from heisenloop.lincheck import KVModel


async def scenario(sim: heisenloop.Simulation) -> None:
    sim.add_node("db", main=kv_server)                     # your real asyncio server
    sim.nemesis(nodes=["db"], faults=("crash", "pause"))   # kill -9 it, freeze it, at random

    async def client(name: str) -> None:
        for i in range(25):
            op = sim.history.invoke(name, ("put", "x", i))
            try:
                await put("db", "x", i)                    # plain asyncio.open_connection inside
            except (OSError, TimeoutError):
                sim.history.info(op)                       # outcome unknown: may have happened
                continue
            sim.history.ok(op)
            # ... and reads, recorded the same way

    await asyncio.gather(*(sim.spawn(client(f"c{i}")) for i in range(3)))
    sim.check_linearizable(KVModel())                      # did every client see one history?


report = heisenloop.explore(scenario, seeds=2000)          # or: heisenloop explore mod:scenario
```

When a seed fails, the linearizability checker says which observation is impossible:

```text
history is NOT linearizable (key 'x'): no legal sequential order exists.
Longest linearizable prefix: 9 of 36 operation(s) in this partition
    7. [  0.1442s ..   0.1521s] c1         put('x', 'c1:5') -> None
    8. [  0.1720s ..   0.1793s] c1         put('x', 'c1:6') -> None
    9. [  0.1823s ..   0.1912s] c0         put('x', 'c0:8') -> None
Model state after that prefix: 'c0:8'
None of the operations that could come next can take effect:
    x [  0.4698s ..   0.6773s] c1         get('x') -> 'c1:6'   <- impossible in this state
    x [  0.4721s ..   0.6845s] c0         get('x') -> 'c1:6'   <- impossible in this state
```

…and `heisenloop replay mod:scenario --seed N --report out.html` gives you the full trace and
the timeline above.

## Your real web stack, unmodified

aiohttp (servers and clients) and httpx run inside the simulation as they are: no mocks, no
transport adapters. A node's name is its hostname, and every fault below applies to the
connections they open:

```python
import asyncio

import httpx
from aiohttp import web

import heisenloop


async def api() -> None:  # an ordinary aiohttp app
    async def hello(request: web.Request) -> web.Response:
        return web.json_response({"hello": request.remote})

    app = web.Application()
    app.router.add_get("/hello", hello)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, port=8080).start()
    await asyncio.Event().wait()


async def main(sim: heisenloop.Simulation) -> None:
    sim.add_node("api", main=api)  # reachable as http://api:8080
    await asyncio.sleep(0.1)
    async with httpx.AsyncClient(timeout=1.0) as client:
        print((await client.get("http://api:8080/hello")).json())
        sim.network.partition(["driver"], ["api"])
        try:
            await client.get("http://api:8080/hello")
        except httpx.ReadTimeout:
            print(f"ReadTimeout at t={sim.now():.3f}")


heisenloop.run(main)
```

```text
{'hello': '10.0.255.254'}
ReadTimeout at t=1.109
```

[`examples/http_payments.py`](examples/http_payments.py) is a payments API (aiohttp) that charges
cards through a bank (another aiohttp app), called by a checkout client (httpx) that retries
requests which time out. The nemesis gives the bank GC pauses. heisenloop finds the double charge
on the first seed — not only in the naive version, but also in the one that replays stored
responses by `Idempotency-Key`, because it stores the response *after* calling the bank:

```text
$ heisenloop replay examples.http_payments:check_then_act --seed 0 --trace 400 | grep -E "o0|pause|resume"
AssertionError: order o0 was charged 2 times (at t=[2.8843, 2.9081]); the client got {'transfer': 4, 'order': 'o0'}
[t=    1.264614 step=      98] bank       node.pause       duration=1.5970824376160646
[t=    1.267566 step=     100] -          log              msg=attempt order=o0 attempt=1
[t=    2.267566 step=     176] -          log              msg=retry order=o0 error=ReadTimeout
[t=    2.467566 step=     207] -          log              msg=attempt order=o0 attempt=2
[t=    2.861696 step=     301] bank       node.resume      deferred=8
[t=    2.884273 step=     357] bank       log              msg=charged order=o0 amount=10
[t=    2.908133 step=     442] bank       log              msg=charged order=o0 amount=10
```

The fix reserves the key before doing the work, so a duplicate waits for the original's outcome;
it passes 2000 seeds in CI, at about 45 ms per seed on a laptop core.

What it takes, so you know where the edges are: `loop.getaddrinfo` resolves node names
(including the IDNA-encoded `bytes` that anyio passes); `loop.sock_connect` plus
`create_connection(sock=...)` simulate the raw-socket connect aiohttp performs through
aiohappyeyeballs; aiohttp's aiodns resolver, which sends real DNS queries from a C thread, is
swapped for its `ThreadedResolver`; and httpcore's idle-connection check asks the simulated socket
instead of calling `select()`, so keep-alive pooling behaves as in production. Import aiohttp and
httpx before the simulation starts: the swaps apply to modules that are already loaded.

## It finds real bugs

The [`examples/`](examples) directory holds three small systems with classic durability, locking
and retry mistakes. Each mode differs from the correct one in a single decision:

| example | the mistake | first failing seed | time to find |
|---|---|---:|---:|
| [`wal_kv`](examples/wal_kv.py) `buggy_ack` | acknowledges a write before `fsync` | 0 | 0.15 s |
| [`wal_kv`](examples/wal_kv.py) `buggy_dirty_reads` | serves a write before it is durable | 21 | 0.46 s |
| [`wal_kv`](examples/wal_kv.py) `buggy_no_truncate` | recovery keeps a torn record | 1 | 0.05 s |
| [`wal_kv`](examples/wal_kv.py) `buggy_unsynced_recovery` | recovery trusts the page cache | 280 | 11.1 s |
| [`lease_lock`](examples/lease_lock.py) `unsafe` | lock lease, no fencing | 0 | 0.08 s |
| [`lease_lock`](examples/lease_lock.py) `check_clock` | re-checks the lease clock before writing | 10 | 0.86 s |
| [`lease_lock`](examples/lease_lock.py) `fenced_writes` | fencing tokens checked on writes only | 12 | 1.18 s |
| [`http_payments`](examples/http_payments.py) `no_key` | retries a POST without an idempotency key | 0 | 0.21 s |
| [`http_payments`](examples/http_payments.py) `check_then_act` | stores the idempotency key after the work | 0 | 0.04 s |

The correct versions pass thousands of seeds (`wal_kv:correct`, `lease_lock:fenced` and
`http_payments:reserved`, 2000 each in CI). Numbers from [`benchmarks/hunt.py`](benchmarks/hunt.py),
Python 3.12, one laptop core.

Two of those rows were not planned:

* **`buggy_unsynced_recovery`** was the "correct" version until heisenloop found a seed where it
  failed. After a *process* crash, the log's unsynced tail still sits in the kernel's page cache;
  recovery replayed it and served it to clients, and a power failure a moment later took it back.
  Readers had seen values that, as far as the disk was concerned, never existed. PostgreSQL
  fsyncs its whole data directory before crash recovery (`SyncDataDirectory`) for exactly this
  reason; the fixed version fsyncs the log before serving.
* **`fenced_writes`** is the textbook fix from Kleppmann's
  [*How to do distributed locking*](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html):
  storage rejects writes carrying an old fencing token. It is not enough when the lock protects a
  read-modify-write — the new holder may *read* before the stale holder's write lands. Reads
  need the token too.

## What can go wrong (on purpose)

| fault | how | what your code experiences |
|---|---|---|
| process crash (`kill -9`) | `node.crash()` | tasks stop mid-`await`: no `finally`, no `except`. Peers get `ConnectionResetError`. File writes survive in the page cache. |
| power failure | `node.crash(hard=True)` | peers hear nothing and must time out. Unsynced writes are lost or torn; un-synced directory entries vanish. |
| GC / VM pause | `node.pause(seconds)` | the node freezes, the world does not: leases expire, peers time out, segments queue up. |
| partition | `sim.network.partition(...)`, `isolate`, `block` | segments are dropped; TCP retransmits with exponential backoff, then gives up. |
| slow links | `sim.network.clog(a, b, seconds)`, `set_latency` | delay without loss, FIFO per direction. |
| fragmentation | on by default | one `write()` may arrive as several reads — framing bugs surface. |
| lying clocks | `node.set_clock(offset=..., drift=...)` | the wall clock steps; clocks drift; `time.monotonic()` never goes backwards. |
| lossy datagrams | `Simulation(network={"udp_loss": ..., "udp_duplicate": ...})` | UDP drops, duplicates and reorders. |
| rare code paths | `if heisenloop.buggify(): ...` in your own code | FoundationDB-style fault points: off in production, sometimes on in simulation. |
| all of it, randomly | `sim.nemesis(faults=(...))` | a seeded, Jepsen-style adversary. |

Disks follow what POSIX actually promises rather than what laptops usually do: `write()` lands
in a volatile page cache, `fsync()` makes contents durable, and a new file's directory entry
needs an `fsync` of the directory too (`disk.sync_dir()`), or it may disappear.

## pytest and the command line

```bash
pytest --hl-seeds 5000                # soak: run every @simulate test on 5000 seeds
pytest -k failover --hl-seed 1337     # replay one seed
HEISENLOOP_SEED=1337 python -m pytest # same, via the environment

heisenloop explore     examples.wal_kv:buggy_ack --seeds 1000 --report-dir reports/
heisenloop replay      examples.wal_kv:buggy_ack --seed 0 --report out.html --trace 40
heisenloop determinism examples.wal_kv:correct --seed 7 --runs 5
```

Every failing seed is replayed once more before it is reported, and the two runs' trace
digests must match: if they do not, something nondeterministic leaked into your test (a real
thread, a module-level cache) and heisenloop tells you the first event where the runs diverged.

## Speed

```text
$ python benchmarks/throughput.py        # Python 3.12, Windows, one core
timers             328,515 timers/s
task switches      733,508 switches/s
TCP round trips     13,635 round trips/s   (131,301 callbacks/s)
```

A full `wal_kv` run — a database, three clients, four crashes, ~1,100 callbacks and a
linearizability check — takes about 20 ms and simulates ~1.6 s: roughly 50 seeds per second
per core.

## How it works

* **A custom event loop.** `SimLoop` implements `asyncio.AbstractEventLoop` from scratch. The
  clock is a number that jumps straight to the next timer, so idle time costs nothing. Timers
  due at the same instant are ordered by the seed, and an optional `scheduler="random"`
  shuffles every batch of ready callbacks to explore task interleavings.
* **One seed, many streams.** Every source of randomness (latency, faults, tie-breaking,
  `os.urandom`, the `random` module, your `sim.random`) draws from its own stream, derived from
  the seed with BLAKE2b. Adding a log line does not shift the fault schedule, so a failing seed
  keeps failing while you investigate it.
* **Nodes are incarnations.** Each node boot is an *incarnation* carried in a `ContextVar` that
  every callback captures when it is scheduled. Crashing a node marks the incarnation dead and
  the loop silently drops its callbacks — the only way to get `kill -9` semantics in Python,
  where cancelling a task would run its `finally` blocks.
* **The world is patched while it runs.** `time.time()`, `time.monotonic()`, `time.sleep()`,
  `os.urandom()` and the `random` module are virtual for the duration of a run (and restored
  afterwards); the cyclic GC is paused so finalizers cannot fire at allocation-dependent moments;
  aiohttp's DNS resolver and httpcore's socket-readability check are pointed at the simulation.
* **Everything is traced.** Network segments, crashes, fsyncs, faults and your `heisenloop.log()`
  calls form a trace with a running BLAKE2b digest — the fingerprint used to prove a replay is
  exact, and the data behind the HTML report.
* **Linearizability checking** follows Wing & Gong's search with Lowe's memoization (as in
  Porcupine), checks independent keys separately (P-compositionality) and gives operations of
  unknown outcome Jepsen's semantics. The test suite cross-checks it against a brute-force
  oracle on random histories.

The [design notes](docs/design.md) go deeper, including the bugs that heisenloop found in itself.

## Limitations

* Single-threaded asyncio code. Subprocesses, signals, TLS and raw-socket I/O raise
  `NotSimulated` instead of silently escaping the simulation, and a real thread that calls back
  into the loop fails the run with `NondeterminismError`; `run_in_executor` runs inline. Raw
  sockets are supported only for the connect-then-hand-over pattern aiohttp uses.
* I/O must go through asyncio's transports (streams, protocols, datagram endpoints). Libraries
  that open their own sockets in C bypass the simulation.
* TCP is modelled as a reliable byte stream with latency, loss, retransmission and resets — no
  congestion control or flow-control windows.
* Clock skew changes what code *reads* from the clock functions; timers (`asyncio.sleep`) run on
  the ideal shared clock.
* Coroutines of crashed nodes never run again during the simulation; Python still runs their
  `finally` blocks when they are closed after the run ends.
* A seed is reproducible on the same Python and library versions. asyncio's (and aiohttp's)
  internals differ between releases, so the same seed may explore a different interleaving on
  3.11 and on 3.13.

## Prior art

FoundationDB's simulation testing (Will Wilson, *Testing Distributed Systems w/ Deterministic
Simulation*, Strange Loop 2014) · TigerBeetle's VOPR · Antithesis · madsim and turmoil (Rust) ·
Jepsen, Knossos and Porcupine · Martin Kleppmann, *How to do distributed locking* (2016).

## License

[MIT](LICENSE)
