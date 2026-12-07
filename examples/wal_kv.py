"""A tiny durable key-value server -- and four ways to get durability wrong.

The server speaks newline-delimited JSON over TCP and keeps a write-ahead
log (WAL) on its node's disk.  Writes are *group-committed*: a background
flusher fsyncs the log every few milliseconds and completes all the writes
of that batch together, which is how real databases amortize fsync cost.

``mode`` selects one of five implementations:

``ack-before-fsync``
    Acknowledges a write as soon as it is in the page cache and fsyncs
    later.  A power failure in that window loses an acknowledged write
    (think ``appendfsync everysec``).

``dirty-reads``
    Acknowledges only after fsync -- but applies the write to memory
    *before* the fsync.  A concurrent read can observe a value that a power
    failure then erases.  Readers saw the future, the future got cancelled.

``no-truncate``
    Fully correct writes and reads, but recovery skips a torn final record
    instead of truncating it.  New records get appended *after* the
    garbage, and the next recovery stops at the garbage: acknowledged
    writes vanish two crashes later.

``unsynced-recovery``
    Recovery replays the log straight out of the page cache.  After a
    *process* crash that log can still hold records that never reached the
    disk; the restarted server serves them, and a later power failure takes
    them back.  PostgreSQL fsyncs its whole data directory before crash
    recovery (``SyncDataDirectory``) for exactly this reason.

``correct``
    Apply-after-fsync, checksummed records, truncate-and-fsync on recovery.

Run it::

    heisenloop explore examples.wal_kv:buggy_ack --seeds 200
    heisenloop explore examples.wal_kv:correct --seeds 2000
    python -m examples.wal_kv          # all five, 300 seeds each
"""

from __future__ import annotations

import asyncio
import functools
import json
import struct
import zlib
from typing import Any

import heisenloop
from heisenloop.lincheck import KVModel

PORT = 6380
FLUSH_INTERVAL = 0.02
MODES = ("ack-before-fsync", "dirty-reads", "no-truncate", "unsynced-recovery", "correct")

_HEADER = struct.Struct(">II")  # length, crc32


def encode_record(record: dict[str, Any]) -> bytes:
    payload = json.dumps(record, separators=(",", ":")).encode()
    return _HEADER.pack(len(payload), zlib.crc32(payload)) + payload


def decode_records(raw: bytes) -> tuple[list[dict[str, Any]], int]:
    """Decode records until the first torn or corrupt one; return them and the valid length."""
    records: list[dict[str, Any]] = []
    pos = 0
    while pos + _HEADER.size <= len(raw):
        length, crc = _HEADER.unpack_from(raw, pos)
        start, end = pos + _HEADER.size, pos + _HEADER.size + length
        if end > len(raw) or zlib.crc32(raw[start:end]) != crc:
            break
        records.append(json.loads(raw[start:end]))
        pos = end
    return records, pos


class KVServer:
    def __init__(self, node: heisenloop.Node, mode: str) -> None:
        if mode not in MODES:
            raise ValueError(f"mode must be one of {MODES}")
        self.disk = node.disk
        self.mode = mode
        self.data: dict[str, Any] = {}
        self.batch: list[tuple[str, Any, asyncio.Future[None] | None]] = []
        self.log: Any = None

    def recover(self) -> None:
        if not self.disk.exists("wal"):
            self.disk.write_bytes("wal", b"", sync=True)  # durable, empty log
        raw = self.disk.read_bytes("wal")
        records, valid = decode_records(raw)
        with self.disk.open("wal", "r+b") as f:
            if valid < len(raw) and self.mode != "no-truncate":
                f.truncate(valid)  # new records must follow the last valid one
            if self.mode != "unsynced-recovery":
                # After a process crash the page cache may still hold records
                # that never reached the disk.  Make them durable *before*
                # serving them, or a power failure takes back what was read.
                f.fsync()
        for rec in records:
            self.data[rec["k"]] = rec["v"]
        self.log = self.disk.open("wal", "ab")

    async def flusher(self) -> None:
        while True:
            await asyncio.sleep(FLUSH_INTERVAL)
            if not self.batch:
                continue
            batch, self.batch = self.batch, []
            if heisenloop.buggify():  # a slow disk: this fsync stalls
                await asyncio.sleep(0.1)
            self.log.fsync()  # one fsync for the whole batch: group commit
            for key, value, waiter in batch:
                if self.mode not in ("ack-before-fsync", "dirty-reads"):
                    self.data[key] = value  # apply only what is durable
                if waiter is not None and not waiter.done():
                    waiter.set_result(None)

    async def put(self, key: str, value: Any) -> None:
        self.log.write(encode_record({"k": key, "v": value}))
        if self.mode == "ack-before-fsync":
            self.data[key] = value
            self.batch.append((key, value, None))
            return  # BUG: acknowledged before it is durable
        if self.mode == "dirty-reads":
            self.data[key] = value  # BUG: visible before it is durable
        waiter = asyncio.get_running_loop().create_future()
        self.batch.append((key, value, waiter))
        await waiter

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while line := await reader.readline():
                req = json.loads(line)
                if req["op"] == "put":
                    await self.put(req["k"], req["v"])
                    resp: dict[str, Any] = {"ok": True}
                else:
                    resp = {"ok": True, "v": self.data.get(req["k"])}
                writer.write(json.dumps(resp).encode() + b"\n")
                await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()


async def kv_main(node: heisenloop.Node, mode: str) -> None:
    server = KVServer(node, mode)
    server.recover()
    flusher = asyncio.create_task(server.flusher())
    srv = await asyncio.start_server(server.handle, port=PORT)
    try:
        async with srv:
            await srv.serve_forever()
    finally:
        flusher.cancel()


class Client:
    """A client with a per-request timeout that reconnects after any error."""

    def __init__(self, host: str) -> None:
        self.host = host
        self.reader: asyncio.StreamReader | None = None
        self.writer: asyncio.StreamWriter | None = None

    async def call(self, request: dict[str, Any], timeout: float = 0.5) -> dict[str, Any]:
        try:
            if self.writer is None:
                self.reader, self.writer = await asyncio.wait_for(
                    asyncio.open_connection(self.host, PORT), timeout
                )
            assert self.reader is not None
            self.writer.write(json.dumps(request).encode() + b"\n")
            line = await asyncio.wait_for(self.reader.readline(), timeout)
            if not line:
                raise ConnectionResetError("server closed the connection")
            return json.loads(line)  # type: ignore[no-any-return]
        except BaseException:
            self.reset()
            raise

    def reset(self) -> None:
        if self.writer is not None:
            self.writer.close()
        self.reader = self.writer = None


_EXPECTED = (OSError, EOFError, ValueError)  # timeouts, resets, torn replies


async def client_loop(sim: heisenloop.Simulation, name: str, ops: int) -> None:
    client = Client("db")
    rng = sim.random
    for i in range(ops):
        await asyncio.sleep(rng.uniform(0.0, 0.03))
        key = rng.choice("xy")
        if rng.random() < 0.5:
            value = f"{name}:{i}"
            op = sim.history.invoke(name, ("put", key, value))
            try:
                await client.call({"op": "put", "k": key, "v": value})
            except _EXPECTED:
                sim.history.info(op)  # may or may not have been applied
                await asyncio.sleep(0.05)
                continue
            sim.history.ok(op)
        else:
            op = sim.history.invoke(name, ("get", key))
            try:
                resp = await client.call({"op": "get", "k": key})
            except _EXPECTED:
                sim.history.fail(op)  # a failed read changes nothing
                await asyncio.sleep(0.05)
                continue
            sim.history.ok(op, resp.get("v"))
    client.reset()


async def scenario(sim: heisenloop.Simulation, mode: str = "correct", crashes: int = 2) -> None:
    db = sim.add_node("db", main=functools.partial(kv_main, mode=mode))
    rng = sim.random

    async def chaos() -> None:
        for _ in range(crashes):
            await asyncio.sleep(rng.uniform(0.05, 0.4))
            db.crash(hard=rng.random() < 0.5)
            await asyncio.sleep(rng.uniform(0.01, 0.2))
            db.start()

    chaos_task = sim.spawn(chaos())
    await asyncio.gather(*(sim.spawn(client_loop(sim, f"c{i}", 25)) for i in range(3)))
    await chaos_task
    sim.check_linearizable(KVModel())


async def buggy_ack(sim: heisenloop.Simulation) -> None:
    await scenario(sim, "ack-before-fsync")


async def buggy_dirty_reads(sim: heisenloop.Simulation) -> None:
    await scenario(sim, "dirty-reads")


async def buggy_no_truncate(sim: heisenloop.Simulation) -> None:
    await scenario(sim, "no-truncate", crashes=4)


async def buggy_unsynced_recovery(sim: heisenloop.Simulation) -> None:
    await scenario(sim, "unsynced-recovery", crashes=4)


async def correct(sim: heisenloop.Simulation) -> None:
    await scenario(sim, "correct", crashes=4)


TARGETS = (buggy_ack, buggy_dirty_reads, buggy_no_truncate, buggy_unsynced_recovery, correct)

if __name__ == "__main__":
    for target in TARGETS:
        report = heisenloop.explore(target, seeds=300, check_determinism=False)
        first = report.failures[0].seed if report.failures else None
        print(
            f"{target.__name__:<18} first failing seed: {first}  ({report.summary().splitlines()[0]})"
        )
