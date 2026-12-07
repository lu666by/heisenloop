"""Distributed locks need fencing tokens: a lease, a pause and a lost update.

Three workers share a counter kept by a storage service.  Each round, a
worker takes a *lease* from a lock service, reads the counter, works for a
moment, and writes back counter + 1.  A lease lapses on its own after
``TTL`` seconds, so that a crashed holder cannot block everybody forever --
and that is the trap: a holder that is merely *slow* (a GC pause, a VM
migration) wakes up after its lease has lapsed and somebody else holds the
lock, and writes anyway.  This is the scenario of Martin Kleppmann's essay
"How to do distributed locking" (2016).

``mode`` selects the protocol:

``unsafe``
    Trusts the lease blindly.  One pause between the read and the write and
    two workers interleave their read-modify-writes: a lost update.

``check-clock``
    Re-checks ``time.monotonic()`` against the lease deadline right before
    writing.  That catches most pauses -- but not one that strikes *after*
    the check.  (A ``buggify`` point stalls exactly there, the way
    FoundationDB forces rare paths in simulation.)

``fenced-writes``
    Every lease carries a *fencing token* that grows with each grant, and
    storage rejects writes whose token is older than the newest it has seen.
    Still broken: the new holder may have *read* the counter before the old
    holder's write landed.  For a read-modify-write, reads need fencing too.

``fenced``
    The token goes with every request, reads included.  No clock reasoning
    anywhere, and safe against pauses of any length.

Run it::

    heisenloop explore examples.lease_lock:unsafe --seeds 100
    heisenloop explore examples.lease_lock:fenced --seeds 2000
    python -m examples.lease_lock      # all four, 300 seeds each
"""

from __future__ import annotations

import asyncio
import functools
import json
import time
from collections.abc import Callable
from typing import Any

import heisenloop

TTL = 0.5  # lease length in seconds
LOCK_PORT = 7000
STORE_PORT = 7001
MODES = ("unsafe", "check-clock", "fenced-writes", "fenced")

Reply = dict[str, Any]


async def serve(port: int, handler: Callable[[dict[str, Any]], Reply]) -> None:
    """A newline-delimited JSON request/reply server."""

    async def on_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while line := await reader.readline():
                writer.write(json.dumps(handler(json.loads(line))).encode() + b"\n")
                await writer.drain()
        except ConnectionError:
            pass
        finally:
            writer.close()

    server = await asyncio.start_server(on_client, port=port)
    async with server:
        await server.serve_forever()


class LockService:
    """Grants one lease at a time; a lease lapses after ``TTL`` seconds."""

    def __init__(self) -> None:
        self.token = 0  # fencing token of the latest grant
        self.expires = float("-inf")

    def handle(self, req: dict[str, Any]) -> Reply:
        now = time.monotonic()
        if req["op"] == "acquire":
            if now < self.expires:
                return {"ok": False}
            self.token += 1
            self.expires = now + TTL
            heisenloop.log("lease granted", to=req["client"], token=self.token)
            return {"ok": True, "token": self.token}
        if req["op"] == "release" and req["token"] == self.token:
            self.expires = float("-inf")
        return {"ok": True}


class Storage:
    """A single integer, optionally guarded by fencing tokens."""

    def __init__(self, mode: str) -> None:
        self.value = 0
        self.newest = 0  # the newest fencing token seen so far
        self.fence_writes = mode in ("fenced-writes", "fenced")
        self.fence_reads = mode == "fenced"

    def handle(self, req: dict[str, Any]) -> Reply:
        fenced = self.fence_writes if req["op"] == "write" else self.fence_reads
        token = req.get("token")
        if fenced and token is not None:
            if token < self.newest:
                return {"ok": False, "error": f"stale token {token} < {self.newest}"}
            self.newest = token
        if req["op"] == "write":
            self.value = req["value"]
            return {"ok": True}
        return {"ok": True, "value": self.value}


async def lock_main() -> None:
    await serve(LOCK_PORT, LockService().handle)


async def store_main(mode: str) -> None:
    await serve(STORE_PORT, Storage(mode).handle)


class Rpc:
    """One connection, one request at a time, a timeout, reconnect on error."""

    def __init__(self, host: str, port: int) -> None:
        self.host, self.port = host, port
        self.streams: tuple[asyncio.StreamReader, asyncio.StreamWriter] | None = None

    async def call(self, request: dict[str, Any], timeout: float = 1.0) -> Reply:
        try:
            if self.streams is None:
                self.streams = await asyncio.wait_for(
                    asyncio.open_connection(self.host, self.port), timeout
                )
            reader, writer = self.streams
            writer.write(json.dumps(request).encode() + b"\n")
            line = await asyncio.wait_for(reader.readline(), timeout)
            if not line:
                raise ConnectionResetError("connection closed by peer")
            return json.loads(line)  # type: ignore[no-any-return]
        except BaseException:
            self.close()
            raise

    def close(self) -> None:
        if self.streams is not None:
            self.streams[1].close()
            self.streams = None


_EXPECTED = (OSError, EOFError, ValueError)  # timeouts, resets, torn replies


async def increment(mode: str, token: int, deadline: float, store: Rpc) -> str:
    """One read-modify-write under a lease; returns how it ended."""
    fence = {"token": token} if mode in ("fenced-writes", "fenced") else {}
    try:
        reply = await store.call({"op": "read", **fence})
    except _EXPECTED:
        return "failed"  # nothing was written
    if not reply["ok"]:
        return "rejected"
    await asyncio.sleep(heisenloop.rng().uniform(0.01, 0.1))  # the actual "work"
    if mode == "check-clock":
        if time.monotonic() >= deadline:
            return "expired"  # our lease is gone: do not write
        if heisenloop.buggify(0.5):
            await asyncio.sleep(0.3)  # a stall *after* the check: GC, page fault, ...
    try:
        reply = await store.call({"op": "write", "value": reply["value"] + 1, **fence})
    except _EXPECTED:
        return "unknown"  # the write may or may not have happened
    return "acked" if reply["ok"] else "rejected"


async def worker(name: str, mode: str, rounds: int, tally: dict[str, int]) -> None:
    lock, store = Rpc("lock", LOCK_PORT), Rpc("store", STORE_PORT)
    rng = heisenloop.rng()
    for _ in range(rounds):
        while True:  # take the lease
            asked = time.monotonic()
            try:
                grant = await lock.call({"op": "acquire", "client": name})
            except _EXPECTED:
                grant = {"ok": False}
            if grant["ok"]:
                break
            await asyncio.sleep(rng.uniform(0.01, 0.05))
        # The lease was granted after we asked, so it lapses before this.
        outcome = await increment(mode, grant["token"], asked + TTL, store)
        tally[outcome] = tally.get(outcome, 0) + 1
        try:
            await lock.call({"op": "release", "token": grant["token"]})
        except _EXPECTED:
            pass  # the lease will lapse on its own
    lock.close()
    store.close()


async def scenario(sim: heisenloop.Simulation, mode: str, rounds: int = 12) -> None:
    if mode not in MODES:
        raise ValueError(f"mode must be one of {MODES}")
    sim.add_node("lock", main=lock_main)
    sim.add_node("store", main=functools.partial(store_main, mode))
    names = ["w0", "w1", "w2"]
    for name in names:
        sim.add_node(name)
    # GC pauses on the workers only: the services themselves stay healthy.
    nemesis = sim.nemesis(nodes=names, faults=("pause",), interval=(0.1, 0.8), duration=(0.2, 1.0))
    tally: dict[str, int] = {}
    await asyncio.gather(*(sim.node(n).spawn(worker, n, mode, rounds, tally) for n in names))
    nemesis.stop()

    final = (await Rpc("store", STORE_PORT).call({"op": "read"}))["value"]
    acked, unknown = tally.get("acked", 0), tally.get("unknown", 0)
    sim.log("done", counter=final, **tally)
    if not acked <= final <= acked + unknown:
        raise AssertionError(
            f"lost update: {acked} increments were acknowledged ({unknown} more in "
            f"doubt), but the counter reads {final}"
        )


async def unsafe(sim: heisenloop.Simulation) -> None:
    await scenario(sim, "unsafe")


async def check_clock(sim: heisenloop.Simulation) -> None:
    await scenario(sim, "check-clock")


async def fenced_writes(sim: heisenloop.Simulation) -> None:
    await scenario(sim, "fenced-writes")


async def fenced(sim: heisenloop.Simulation) -> None:
    await scenario(sim, "fenced")


TARGETS = (unsafe, check_clock, fenced_writes, fenced)

if __name__ == "__main__":
    for target in TARGETS:
        report = heisenloop.explore(target, seeds=300, check_determinism=False)
        first = report.failures[0].seed if report.failures else None
        print(
            f"{target.__name__:<14} first failing seed: {first}  ({report.summary().splitlines()[0]})"
        )
