"""Raw speed of the simulator: timers, task switches and TCP round trips.

python benchmarks/throughput.py
"""

from __future__ import annotations

import asyncio
import platform
import time

import heisenloop


async def timers(n: int) -> None:
    loop = asyncio.get_running_loop()
    done = loop.create_future()
    remaining = n

    def tick() -> None:
        nonlocal remaining
        remaining -= 1
        if remaining == 0:
            done.set_result(None)

    for i in range(n):
        loop.call_later(i * 0.001, tick)
    await done


async def task_switches(n: int) -> None:
    async def worker() -> None:
        for _ in range(n // 100):
            await asyncio.sleep(0)

    await asyncio.gather(*(worker() for _ in range(100)))


async def tcp_round_trips(sim: heisenloop.Simulation, n: int) -> None:
    async def echo(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        while line := await reader.readline():
            writer.write(line)
        writer.close()

    async def server() -> None:
        srv = await asyncio.start_server(echo, port=9)
        async with srv:
            await srv.serve_forever()

    sim.add_node("echo", main=server)
    await asyncio.sleep(0.01)
    reader, writer = await asyncio.open_connection("echo", 9)
    for _ in range(n):
        writer.write(b"ping\n")
        await reader.readline()
    writer.close()


def bench(label: str, unit: str, n: int, target: object) -> None:
    sim = heisenloop.Simulation(seed=0)
    started = time.perf_counter()
    sim.run(target, n)
    wall = time.perf_counter() - started
    print(
        f"{label:<22} {n / wall:>12,.0f} {unit}/s   "
        f"({sim.loop.steps / wall:,.0f} callbacks/s, {sim.now():,.1f} s simulated in {wall:.2f} s)"
    )


def main() -> None:
    print(f"Python {platform.python_version()} on {platform.system()} {platform.machine()}")
    bench("timers", "timers", 200_000, timers)
    bench("task switches", "switches", 200_000, task_switches)
    bench("TCP round trips", "round trips", 20_000, tcp_round_trips)


if __name__ == "__main__":
    main()
