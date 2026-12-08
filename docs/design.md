# heisenloop design notes

This document explains how heisenloop turns an ordinary asyncio program into a deterministic,
fault-injected simulation, which trade-offs it makes, and which bugs it found in itself on the
way. It assumes you know asyncio's event loop at the level of `call_soon` / `call_at` and
`Future`.

* [Goals](#goals)
* [Architecture](#architecture)
* [The event loop](#the-event-loop)
* [Removing nondeterminism](#removing-nondeterminism)
* [Nodes, incarnations and `kill -9`](#nodes-incarnations-and-kill--9)
* [The network](#the-network)
* [The disk](#the-disk)
* [Clocks](#clocks)
* [Randomness: one seed, many streams](#randomness-one-seed-many-streams)
* [buggify](#buggify)
* [Checking linearizability](#checking-linearizability)
* [Exploration, replay and the trace digest](#exploration-replay-and-the-trace-digest)
* [Bugs heisenloop found in heisenloop](#bugs-heisenloop-found-in-heisenloop)
* [Non-goals and limitations](#non-goals-and-limitations)

## Goals

1. **Determinism.** A run is a pure function of `(code, seed, Python version)`. Re-running a
   seed reproduces every event in the same order at the same virtual time.
2. **No changes to the code under test.** Production code keeps using `asyncio.open_connection`,
   `asyncio.start_server`, `asyncio.wait_for`, `time.monotonic()`, `uuid.uuid4()`. Simulation
   concerns live in the test scenario, plus optional `heisenloop.buggify()` points.
3. **Realistic faults.** Crashes, pauses, partitions, lossy disks and skewed clocks behave like
   their real counterparts, including the unpleasant parts (`finally` blocks do not run on
   `kill -9`; `fsync` of a file does not persist its directory entry).
4. **Speed.** Idle time is free; a scenario that simulates seconds of activity finishes in tens
   of milliseconds, so exploring thousands of seeds is routine.
5. **Explanations.** A failure comes with the seed, a replay command, a determinism verdict, the
   last trace events, an HTML timeline and — for history checks — the impossible observation.

## Architecture

```
                 heisenloop.explore / @simulate / CLI
                               |
                     Simulation(seed)  --------------------  Trace (events + BLAKE2b digest)
          ________________/    |     \__________________          ^
         /                     |                        \         | every component records
   SimLoop                  Network                   Nodes ------+
   virtual clock            TCP-like streams          incarnation (ContextVar)
   ready queue (FIFO)       UDP-like datagrams        SimDisk (page cache / durable)
   timer heap               partitions, latency,      clock offset / drift
   deadlock detection       retransmission, RST       pause / crash / restart
         \                     |                        /
          \____________________|_______________________/
                               |
                RngStreams: derive_seed(seed, "network"), ("nemesis"), ...
                               |
            patched_environment: time.*, os.urandom, random, gc
```

A `Simulation` owns everything. Nodes are named machines with an IP address, a disk and an
optional `main` coroutine that runs at every boot. The test scenario itself runs on a
pseudo-node called `driver`, which can talk to the network but can never crash.

## The event loop

`SimLoop` subclasses `asyncio.AbstractEventLoop` directly rather than `BaseEventLoop`, because
`BaseEventLoop` is built around a selector and a real clock. The core is small:

* `_ready`: a deque of handles to run now, FIFO by default.
* `_timers`: a heap of `(when, tie, seq, handle)`. `tie` is drawn from the seed when
  `randomize_ties=True` (the default), so two timers due at the same instant run in a
  seed-dependent order; `seq` keeps the order total.
* `_run_once()`: if nothing is ready, **jump the clock** to the earliest timer; move every due
  timer to the ready queue; run the batch of handles that were ready when the step began.

Three properties fall out of that structure:

* **Idle time is free.** `asyncio.sleep(3600)` costs one heap push and one pop.
* **Deadlocks are detectable.** If the main task is not done, nothing is ready and no timer is
  pending, nothing can ever happen again. `SimLoop` raises `Deadlock` with a description of
  every live task and the `await` chain it is stuck in (walking `cr_await`).
* **Busy loops are detectable.** `max_steps` bounds the number of callbacks and `max_time` the
  virtual time, so a livelock fails fast with `SimulationLimitExceeded` instead of hanging CI.

`scheduler="random"` shuffles each batch of ready handles with a seeded RNG. FIFO is the
default because asyncio itself is FIFO and most real interleaving comes from I/O timing, which
the network model already randomizes; the random scheduler is there for code whose correctness
depends on the order of same-instant wake-ups.

Other details worth knowing:

* `run_in_executor` (and therefore `asyncio.to_thread`) runs the function **inline**: a thread
  pool would reintroduce OS scheduling.
* `call_soon_threadsafe` from another thread raises `NondeterminismError`; so does anything else
  that would let a real thread into the simulated world.
* Unsupported APIs (`add_reader`, subprocesses, signal handlers, TLS) raise `NotSimulated` with a
  message that says what to do instead. Silent fallbacks to real I/O would break determinism
  without anyone noticing.
* In **strict mode** (the default), an exception that reaches the loop's exception handler — an
  error in a callback, or "Task exception was never retrieved" — fails the run with
  `UnhandledError`. Connection resets and timeouts in forgotten tasks are tolerated, because a
  fault-injection test produces lots of them by design.

## Removing nondeterminism

Running on a virtual clock is not enough; every other source of nondeterminism has to be
pinned down or rejected. For the duration of a run, `patched_environment` replaces:

| source | treatment |
|---|---|
| `time.time`, `time.monotonic`, `time.perf_counter` (+ `_ns`) | virtual time, including the current node's clock skew |
| `time.sleep` | advances virtual time (it blocks the loop, as it would for real) and records a `blocking.sleep` event — a smell worth seeing in the trace |
| `os.urandom`, `random.SystemRandom`, `uuid.uuid4`, `secrets` | a seeded entropy stream |
| the global `random` module | reseeded from the seed, state restored afterwards |
| cyclic garbage collector | paused; finalizers (async generators, futures) would otherwise run at allocation-dependent moments |
| task names | `Task-N` from a per-simulation counter instead of the process-global one |

Two sources cannot be patched from inside the process, so they are handled differently:

* **String hash randomization.** Iterating over a `set` of strings follows hash order, which is
  salted per process. Within one `explore` that is harmless; across processes it can change the
  path. The CLI re-executes itself with `PYTHONHASHSEED=0` unless the variable is already set.
* **`id()`-ordered containers.** A `set` of arbitrary objects iterates by address. heisenloop's
  own data structures avoid that (insertion-ordered dicts, explicit sequence numbers); the
  determinism checker catches it in user code.

## Nodes, incarnations and `kill -9`

Real processes die without running cleanup code. Python has no direct equivalent: cancelling a
task throws `CancelledError` into it, which runs every `finally` block and `__aexit__` on the
way out — a graceful shutdown, not a crash. Code that is correct only because its cleanup
always runs is exactly the code a crash test should break.

heisenloop models a node's lifetime as an **incarnation**:

1. `node.start()` creates a new `Incarnation` and a fresh `contextvars.Context` holding it.
2. Every task spawned on the node runs in that context; tasks it creates inherit it.
3. Every handle the loop creates — `call_soon`, `call_at`, transport callbacks — records the
   incarnation that was current when it was **scheduled**.
4. `node.crash()` marks the incarnation dead. From then on `_run_once` drops its handles without
   running them. Tasks are frozen mid-`await`; no `finally` runs; file handles opened by the
   incarnation raise `EBADF`; its sockets are reset (process crash) or go silent (power loss).
5. `node.start()` boots a new incarnation, which runs `main` again from the top — with nothing
   but what survived on disk.

`node.pause(d)` uses the same mechanism differently: handles of a paused node are *deferred*
into a side list and released, in order, when the pause ends. Nothing on the node runs, while
the rest of the world keeps going — leases expire, peers time out, segments pile up. That is
precisely what a stop-the-world GC pause or a VM migration does.

One caveat cannot be engineered away. A suspended Python coroutine can only be destroyed by
closing it, and closing it runs its `finally` blocks. heisenloop keeps frozen tasks of dead
incarnations alive until the run ends and closes them only then, after the simulated world
has stopped. During the run, dead code never executes.

## The network

The network gives asyncio transports that behave like TCP and UDP *as observed by the
application*, without simulating packets byte for byte.

**Streams.** `create_connection` / `create_server` on `SimLoop` produce `SimTransport`s. A
connection consists of two `_Channel`s, one per direction. Each `write()` becomes up to
`max_fragments` `DATA` segments (fragmentation is on by default — code that assumes one write
is one read breaks, as it does in production). A segment's delivery time is
`max(now + latency, last delivery on this channel)`, which keeps each direction FIFO while
latency stays random.

When a segment is due but the link is blocked (partition, isolation, a crashed destination),
the channel does what TCP does: it keeps the segment, re-arms itself after an RTO that doubles
from `rto_min` to `rto_max`, and delivers everything in order once the link heals. If the link
stays down longer than `connect_timeout` (during the handshake) or `tcp_timeout`, the sender's
connection fails with `TimeoutError`. Stale messages arriving long after they were sent are a
classic source of distributed-systems bugs, and this model produces them naturally.

**Crashes.** A process crash (`crash()`) leaves the kernel alive: every connection of the dead
incarnation is reset, so peers see `ConnectionResetError` right away. A power failure
(`crash(hard=True)`) sends nothing. Peers only notice when their own writes time out — or never,
if they only read, which is why real systems need heartbeats. A segment that arrives for a
connection the receiver no longer knows (after a reboot) is answered with `RST`, just like a
real socket.

**Datagrams.** `create_datagram_endpoint` gives `SimDatagramTransport`s with independent
per-datagram latency (so they reorder), optional loss (`udp_loss`) and duplication
(`udp_duplicate`).

**Not modelled:** congestion control, flow-control windows, Nagle, MSS, half-open detection
beyond the timeouts above. They change performance, not the set of possible observations, which
is what a correctness test cares about.

## The disk

Each node has a `SimDisk` with a binary file API (`open` with `rb`/`wb`/`ab`/`xb`/`+` modes,
`read_bytes`, `write_bytes`, `rename`, `remove`, `fsync`, `sync_dir`, `atomic_write`). It models
what POSIX *promises*:

* Every inode has `data` (what readers see: page cache) and `durable` (what is on the platter).
  `fsync()` copies the former to the latter.
* The directory has a volatile name table and a durable one; `sync_dir()` (an `fsync` of the
  directory) copies one to the other. A file that was created and fsynced but whose directory
  was not synced disappears in a power failure — the bug that `atomic_write` (write to a
  temporary file, `fsync`, rename, `fsync` the directory) exists to prevent.
* A **process crash** changes nothing on disk. The page cache belongs to the kernel, which is
  still running; unsynced data is still unsynced, but not lost.
* A **power failure** rolls every file back to its durable contents — except that, with
  `torn_writes=True`, an unsynced *append* may leave a random prefix of its tail behind, so
  recovery code must checksum its records.

That last distinction — process crash versus power failure — mattered more than expected; see
[the second self-found bug](#2-torn-bytes-that-survived-were-not-durable) and the
`unsynced-recovery` mode of `examples/wal_kv.py`.

## Clocks

The event loop's clock (`loop.time()`) is ideal and shared: every node's timers fire at the
true virtual time. What code *reads* from the clock functions can lie per node:

* `offset` steps the wall clock (`time.time()`), like an NTP step or a wrong `date -s`.
  Monotonic clocks never step.
* `drift` changes the rate of both `time.time()` and `time.monotonic()` from now on. The node
  keeps an anchor `(true time, local reading)` and computes
  `local(t) = base + (t - anchor) * (1 + drift)`; changing the drift re-anchors first, so
  `time.monotonic()` stays continuous and never goes backwards (a drift of −1 or less is
  rejected).

The nemesis' `clock` fault steps and skews a random node's clock for a while and then restores
it — a Jepsen-style clock nemesis.

## Randomness: one seed, many streams

Every consumer of randomness gets its own `random.Random`, seeded with
`BLAKE2b(seed, stream name)`: `network`, `nemesis`, `disk:<node>`, `entropy`, `buggify`, the
user-facing `sim.random`, and so on. BLAKE2b rather than `hash()` because `hash(str)` is salted
per process.

Independent streams make seeds **stable under perturbation**. If everything drew from one
generator, adding a single `heisenloop.log()` call or one more network message would shift every
later random choice, and the failing seed you are debugging would stop failing the moment you
touched the code. With separate streams, the fault schedule does not depend on how many packets
were sent.

## buggify

`heisenloop.buggify(probability=0.25)` is FoundationDB's `BUGGIFY`: a fault-injection point in
production code that is always `False` outside a simulation. Like the original it has two
levels:

1. Each **site** (the calling file, function and line, or an explicit `label`) is switched on for
   the whole run with probability 0.25, decided by the seed alone.
2. A switched-on site fires with `probability` on every call.

The two levels matter. A single coin per call explores "a little bit of everything"; per-site
activation produces runs in which one rare behaviour happens again and again — a slow `fsync`
on every flush, say — which is how states that need the same unlucky event several times in a
row become reachable. `examples/wal_kv.py` uses one site to stall `fsync`; it is what makes the
`unsynced-recovery` bug findable in hundreds of seeds rather than thousands.

## Checking linearizability

Clients record what they did in `sim.history`: `invoke` before an operation, then `ok(output)`,
`fail` (it definitely did not happen) or `info` (it may or may not have happened — a timeout
after the request was sent). `sim.check_linearizable(model)` asks whether some total order of
the operations exists that (a) respects real time — if A returned before B was invoked, A comes
first — and (b) is legal for a sequential model such as a register, a key-value map or a queue.

The checker (`heisenloop.lincheck`) is a Python implementation of the algorithm behind Knossos
and Porcupine:

* **Wing & Gong's search** over a doubly-linked list of call and return entries: repeatedly
  pick an operation whose call precedes the first pending return, apply it to the model, and
  backtrack if a return is reached whose operation has not been linearized.
* **Lowe's memoization**: a cache of `(set of linearized operations, model state)` pairs prunes
  every state reached before through a different order. The set is a Python `int` used as a
  bitset.
* **P-compositionality** (Horn & Kroening): linearizability is a local property, so a key-value
  history is split by key and every key is checked on its own — exponentially smaller searches.
* **Uncertain operations** (`info`, or still pending at the end) get a return time of +∞: they
  may be linearized anywhere after their invocation, or never.
* **Logical timestamps.** Many events share the same *virtual* time. Invocations and returns get
  a strictly increasing sequence number, so the real-time order is exact.

When no order exists, the result reports the longest linearizable prefix found, the model state
after it, and the operations that could have come next but are impossible in that state. Those
are usually the culprits. The test suite cross-checks the checker against a brute-force oracle
(every subset of uncertain operations × every order consistent with real time) on hundreds of
random histories.

## Exploration, replay and the trace digest

`explore(target, seeds=N)` runs the scenario once per seed. For every failure it re-runs the
same seed and compares **trace digests**. The trace records every interesting event (segments,
crashes, fsyncs, faults, history operations, user logs) and folds each one, with its virtual time
and step number, into a running BLAKE2b hash; values are rendered address-free so that object
identities do not leak in. Equal digests prove the replay was the same execution; different
digests mean something nondeterministic got in, and `check_determinism` points at the first
event where two runs diverged.

`@heisenloop.simulate` wraps an `async def` test into a synchronous function that does the same
across seeds and, on failure, re-raises the original exception (so pytest's assertion rewriting
still works) with notes: the seed, a copy-pasteable replay command, the HTML report path, the
determinism verdict and the last events. The pytest plugin only adds `--hl-seeds`, `--hl-seed`
and `--hl-report-dir`.

## Bugs heisenloop found in heisenloop

Building a simulator is a good way to learn how many ways a simulator can lie. Four of them are
worth recording, because each one would have silently weakened every test built on top.

### 1. A digest that could not see time

The first version of `check_determinism` compared trace digests only. A deliberately
nondeterministic test (`await asyncio.sleep(1 + run_counter % 2)`) passed: it recorded no
events, so both runs had the digest of an empty trace, even though they ended at different
virtual times. Every run now ends with a `sim.end` event carrying the outcome, whose time and
step number seal the digest.

### 2. Torn bytes that survived were not durable

`SimDisk` rolled each file back to its durable contents on a power failure and, with torn
writes enabled, kept a random prefix of the unsynced tail — but did not mark that prefix as
durable. A record that survived one crash could vanish at the next crash, without anyone having
written anything in between. The `correct` mode of `examples/wal_kv.py` failed on seed 163
because of it; the checker reported reads of a value that later "un-happened". Fix: whatever
survives a power failure becomes durable. A regression test crashes the same disk three times in
a row and requires identical contents.

### 3. A failed task that could never be collected

A test asserting that an exception in a forgotten task fails the run (strict mode) did not fail.
The task's exception kept a traceback; since Python 3.11 a traceback keeps the calling frames
alive through `f_back`, so the chain was *exception → traceback → `Handle._run` frame →
handle → task step callback → task → exception*. With the cyclic GC paused for determinism,
that cycle was never collected, `Task.__del__` never ran, and "Task exception was never
retrieved" was never reported. Fix: after running a handle, the loop clears its callback and
arguments (as `Handle.cancel()` does), which breaks the cycle.

### 4. A process crash is not a power failure

The disk initially treated every crash as a power failure. That is wrong for `kill -9`: the
kernel survives and so does its page cache. Making the distinction exposed a real bug in the
example database that had been considered correct (now the `unsynced-recovery` mode): after a
process crash, recovery replayed log records that were still only in the page cache, served
them, and a power failure a moment later took them back. PostgreSQL's crash recovery begins by
fsyncing the data directory for exactly this reason.

## Running unmodified aiohttp and httpx

A simulator that only runs code written for it is a toy, so the bar is: an ordinary aiohttp app
and an ordinary httpx client, with no adapters. Getting there took five fixes, each found by
running the real libraries rather than by reading their code:

1. **Host names arrive as bytes.** anyio IDNA-encodes the host before calling
   `loop.getaddrinfo`, so httpx asked for `b"api"`. Name lookup now normalises bytes and
   bracketed IPv6 literals the way the OS resolver does.
2. **aiohttp connects raw sockets.** Since 3.10 its connector calls aiohappyeyeballs, which
   creates a real `socket.socket`, awaits `loop.sock_connect(sock, addr)` and then calls
   `loop.create_connection(sock=sock)`. heisenloop simulates exactly that pattern: `sock_connect`
   runs the simulated handshake (latency, partitions and refusals included) and parks the
   established connection under the socket's identity, with inbound data queued; the later
   `create_connection(sock=...)` adopts it, attaches the protocol and replays the queue. The real
   socket is never connected and is closed at adoption: it is only a name. Other raw-socket I/O
   (`sock_recv`, `sock_sendall`, ...) still raises `NotSimulated`.
3. **aiodns escapes on a C thread.** With aiodns installed, aiohttp's default resolver sends
   *real* DNS queries from a pycares worker thread and delivers the answer with
   `call_soon_threadsafe`. The loop rejected that call, but only the worker thread saw the
   exception and swallowed it, so the run simply hung until aiohttp's timeout fired: a
   `CancelledError` with no hint of the cause. Two changes: a foreign thread calling into the loop
   now fails the run itself with `NondeterminismError` naming the callback, and while a run is
   active aiohttp's `DefaultResolver` is its `ThreadedResolver` (which asks `loop.getaddrinfo`)
   and constructing an `aiodns.DNSResolver` raises `NotSimulated`.
4. **httpcore judges idle connections with `select()`.** Before reusing a pooled keep-alive
   connection it checks whether the server closed it, by polling the socket's file descriptor. A
   simulated socket has none (`fileno()` is `-1`), which httpcore reads as "closed", so every
   request opened a new connection and stale-connection races were impossible to reproduce. The
   simulated socket now answers the same question from the connection's state (queued data, an
   EOF or a reset), and httpcore's check is pointed at it during a run.
5. **httpx imports its backend lazily.** The swap in (4) patches a module attribute, but
   `httpcore._backends.anyio` is imported only when the first client is created, which is inside
   the simulation. If httpx is loaded, the backend is imported before the run starts.
6. **A failed import per lock.** The payments example ran at 30 ms per seed in one environment
   and 350 ms in another. A profile showed 1,100 `stat()` calls per three seeds, all from
   `importlib`: httpcore decides between asyncio and trio by attempting `import sniffio` each
   time it creates a lock or an event, and where sniffio is not installed the import fails, is
   not cached, and searches every `sys.path` entry again. Inside a simulation the answer is
   always asyncio, so heisenloop gives it directly.

The tests in `tests/test_real_libraries.py` pin each of these down: one connection for three
requests, a second connection after the server's keep-alive timeout, a partition that times out
after exactly one virtual second, a crash that resets an in-flight aiohttp request, and identical
trace digests across runs of the payments example.

## Non-goals and limitations

* **Threads and processes.** heisenloop simulates one asyncio event loop. Code that needs
  subprocesses or signals is rejected with `NotSimulated`, and a real thread that calls back into
  the loop fails the run with `NondeterminismError`.
* **C-level I/O.** Libraries that open sockets themselves (most database drivers written in C)
  bypass asyncio's transports and therefore the simulation. Test them through a fake at the
  protocol level, or run their pure-Python equivalents.
* **Performance modelling.** Latency is random and configurable, but there is no bandwidth,
  congestion or CPU model. heisenloop finds wrong answers, not slow ones.
* **Cross-version replay.** A seed reproduces a run on the same Python and library versions. asyncio's
  internals (for example the number of callbacks a stream read takes) differ between releases,
  so the same seed may explore a different interleaving elsewhere.
