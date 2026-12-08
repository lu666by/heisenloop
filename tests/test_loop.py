"""The simulated event loop: virtual time, ordering, limits, patched globals."""

from __future__ import annotations

import asyncio
import os
import random
import threading
import time
import uuid

import pytest

import heisenloop
from heisenloop import (
    Deadlock,
    NondeterminismError,
    NotSimulated,
    SimulationLimitExceeded,
    UnhandledError,
)

REAL_TIME = time.time
REAL_SLEEP = time.sleep


def test_virtual_time_is_instant() -> None:
    async def main() -> float:
        loop = asyncio.get_running_loop()
        start = loop.time()
        await asyncio.sleep(3600)
        return loop.time() - start

    started = time.perf_counter()
    assert heisenloop.run(main) == pytest.approx(3600)
    assert time.perf_counter() - started < 2.0


def test_timer_ties_are_broken_by_the_seed() -> None:
    def order(seed: int) -> list[object]:
        async def main() -> list[object]:
            loop = asyncio.get_running_loop()
            out: list[object] = []
            for i in range(10):
                loop.call_later(1.0, out.append, i)  # ten timers due at the same instant
            loop.call_later(0.5, out.append, "early")
            await asyncio.sleep(2)
            return out

        return heisenloop.run(main, seed=seed)  # type: ignore[no-any-return]

    first = order(1)
    assert first == order(1)
    assert first[0] == "early"
    assert sorted(first[1:]) == list(range(10))  # type: ignore[type-var]
    assert any(order(seed) != first for seed in range(2, 12))


def test_ready_queue_is_fifo_by_default() -> None:
    async def main() -> list[int]:
        loop = asyncio.get_running_loop()
        out: list[int] = []
        for i in range(20):
            loop.call_soon(out.append, i)
        await asyncio.sleep(0)
        return out

    assert heisenloop.run(main) == list(range(20))


def test_random_scheduler_explores_interleavings_reproducibly() -> None:
    async def main() -> tuple[int, ...]:
        out: list[int] = []

        async def worker(i: int) -> None:
            await asyncio.sleep(0)
            out.append(i)

        await asyncio.gather(*(worker(i) for i in range(6)))
        return tuple(out)

    orders = {heisenloop.run(main, seed=s, scheduler="random") for s in range(30)}
    assert len(orders) > 5
    again = [heisenloop.run(main, seed=3, scheduler="random") for _ in range(3)]
    assert len(set(again)) == 1


def test_standard_asyncio_primitives_work() -> None:
    async def main() -> tuple[list[int], float]:
        queue: asyncio.Queue[int] = asyncio.Queue()
        done = asyncio.Event()
        lock = asyncio.Lock()
        results: list[int] = []

        async def producer() -> None:
            for i in range(3):
                await asyncio.sleep(0.1)
                await queue.put(i)
            done.set()

        async def consumer() -> None:
            await done.wait()
            async with lock:
                while not queue.empty():
                    results.append(await queue.get())

        async with asyncio.TaskGroup() as tg:
            tg.create_task(producer())
            tg.create_task(consumer())
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(1.0):
                await asyncio.sleep(5)
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(asyncio.sleep(5), 0.5)
        return results, asyncio.get_running_loop().time()

    results, now = heisenloop.run(main)
    assert results == [0, 1, 2]
    assert now == pytest.approx(1.8)


def test_deadlock_is_detected_and_names_the_stuck_task() -> None:
    async def main() -> None:
        never = asyncio.get_running_loop().create_future()
        await never

    with pytest.raises(Deadlock) as info:
        heisenloop.run(main)
    assert "main" in str(info.value)


def test_virtual_time_limit() -> None:
    async def main() -> None:
        while True:
            await asyncio.sleep(60)

    with pytest.raises(SimulationLimitExceeded):
        heisenloop.run(main, max_time=3600)


def test_step_limit_catches_busy_loops() -> None:
    async def main() -> None:
        while True:
            await asyncio.sleep(0)

    with pytest.raises(SimulationLimitExceeded):
        heisenloop.run(main, max_steps=10_000)


def test_clocks_and_entropy_are_virtual_seeded_and_restored() -> None:
    async def main() -> tuple[object, ...]:
        t0, m0 = time.time(), time.monotonic()
        await asyncio.sleep(10)
        return (
            time.time() - t0,
            time.monotonic() - m0,
            os.urandom(8),
            uuid.uuid4(),
            random.random(),
        )

    a = heisenloop.run(main, seed=7)
    assert a == heisenloop.run(main, seed=7)
    assert a[0] == pytest.approx(10)
    assert a[1] == pytest.approx(10)
    assert a[2:] != heisenloop.run(main, seed=8)[2:]
    assert time.time is REAL_TIME
    assert time.sleep is REAL_SLEEP


def test_blocking_sleep_moves_virtual_time_and_is_traced() -> None:
    sim = heisenloop.Simulation(seed=1)

    async def main() -> float:
        time.sleep(5)  # blocks the whole loop -- in virtual time
        return asyncio.get_running_loop().time()

    assert sim.run(main) == pytest.approx(5)
    assert sim.trace.filter("blocking.sleep")


def test_run_in_executor_runs_inline() -> None:
    async def main() -> int:
        loop = asyncio.get_running_loop()
        a = await loop.run_in_executor(None, sum, [1, 2, 3])
        b = await asyncio.to_thread(max, 4, 5)
        return a + b

    assert heisenloop.run(main) == 11


def test_real_threads_cannot_touch_the_loop() -> None:
    errors: list[BaseException] = []

    async def main() -> None:
        loop = asyncio.get_running_loop()

        def poke() -> None:
            try:
                loop.call_soon_threadsafe(print, "hello from a thread")
            except NondeterminismError as exc:
                errors.append(exc)

        thread = threading.Thread(target=poke)
        thread.start()
        thread.join()
        await asyncio.sleep(60)

    # The thread gets the error -- and so does the run, because a library's
    # worker thread usually swallows it and the run would just hang until
    # some timeout fired.
    with pytest.raises(
        NondeterminismError, match=r"call_soon_threadsafe\(<built-in function print>\)"
    ):
        heisenloop.run(main)
    assert len(errors) == 1


def test_unsupported_loop_features_fail_loudly() -> None:
    async def main() -> None:
        await asyncio.create_subprocess_exec("echo", "hi")

    with pytest.raises(NotSimulated):
        heisenloop.run(main)


def test_strict_mode_surfaces_errors_in_forgotten_tasks() -> None:
    async def main() -> None:
        async def boom() -> None:
            raise KeyError("nobody awaited me")

        task = asyncio.get_running_loop().create_task(boom())
        del task
        await asyncio.sleep(1)

    with pytest.raises(UnhandledError):
        heisenloop.run(main)

    relaxed = heisenloop.Simulation(seed=0, strict=False)
    relaxed.run(main)
    assert relaxed.unhandled_errors


def test_a_simulation_runs_only_once() -> None:
    sim = heisenloop.Simulation(seed=0)

    async def main() -> None:
        pass

    sim.run(main)
    with pytest.raises(RuntimeError):
        sim.run(main)


def test_buggify_sites_are_switched_on_per_run() -> None:
    def fire_counts(seed: int, **options: object) -> list[int]:
        async def main() -> list[int]:
            return [
                sum(heisenloop.buggify(1.0, label=f"site{i}") for _ in range(10)) for i in range(20)
            ]

        return heisenloop.run(main, seed=seed, **options)  # type: ignore[no-any-return]

    counts = fire_counts(1)
    assert set(counts) <= {0, 10}  # a site is either on for the whole run, or off
    assert 0 < counts.count(10) < 20
    assert fire_counts(1) == counts
    assert fire_counts(1, buggify=False) == [0] * 20
    assert heisenloop.buggify() is False  # outside a simulation: never
