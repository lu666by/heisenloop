"""Nodes: kill -9 semantics, GC pauses, lying clocks, the nemesis."""

from __future__ import annotations

import asyncio
import time

import pytest

import heisenloop


def test_crash_is_kill_minus_nine() -> None:
    cleanups: list[int] = []

    async def server(node: heisenloop.Node) -> None:
        boot = node.boots
        try:
            await asyncio.sleep(3600)
        finally:
            cleanups.append(boot)

    async def main(sim: heisenloop.Simulation) -> tuple[int, list[int]]:
        node = sim.add_node("a", main=server)
        await asyncio.sleep(1)
        node.crash()
        await asyncio.sleep(1)
        assert not node.up
        node.start()
        await asyncio.sleep(1)
        return node.boots, list(cleanups)

    boots, cleanups_during_run = heisenloop.run(main)
    assert boots == 2
    # The crashed incarnation never ran its finally block while the world was
    # running.  (Python itself runs it when the dead coroutine is closed after
    # the simulation ends: a suspended coroutine cannot be destroyed otherwise.)
    assert cleanups_during_run == []


def test_pause_freezes_one_node_while_the_world_moves_on() -> None:
    async def main(sim: heisenloop.Simulation) -> dict[str, int]:
        ticks = {"a": 0, "b": 0}

        async def ticker(node: heisenloop.Node) -> None:
            while True:
                await asyncio.sleep(0.1)
                ticks[node.name] += 1

        a = sim.add_node("a", main=ticker)
        sim.add_node("b", main=ticker)
        await asyncio.sleep(0.05)
        a.pause(1.0)
        assert a.paused
        await asyncio.sleep(1.0)
        return dict(ticks)

    ticks = heisenloop.run(main)
    assert ticks["b"] == 10
    assert ticks["a"] == 0


def test_clock_drift_is_continuous_and_offset_moves_only_the_wall_clock() -> None:
    async def main(sim: heisenloop.Simulation) -> list[tuple[float, float]]:
        node = sim.add_node("a")
        readings: list[tuple[float, float]] = []

        async def probe() -> None:
            readings.append((time.time(), time.monotonic()))

        await node.spawn(probe)
        node.set_clock(drift=1.0)  # runs at double speed
        await asyncio.sleep(1)
        await node.spawn(probe)
        node.set_clock(drift=-0.5)  # half speed from now on: no jump back
        await asyncio.sleep(1)
        await node.spawn(probe)
        node.set_clock(offset=-100.0)  # an NTP step of the wall clock
        await node.spawn(probe)
        return readings

    r = heisenloop.run(main)
    mono = [m for _, m in r]
    assert mono[1] - mono[0] == pytest.approx(2.0)
    assert mono[2] - mono[1] == pytest.approx(0.5)
    assert mono[3] == pytest.approx(mono[2])  # monotonic clocks never step
    assert r[3][0] - r[2][0] == pytest.approx(-100.0)


def test_drift_must_keep_the_clock_moving_forward() -> None:
    async def main(sim: heisenloop.Simulation) -> None:
        with pytest.raises(ValueError):
            sim.add_node("a").set_clock(drift=-1.0)

    heisenloop.run(main)


def test_nemesis_injects_faults_and_cleans_up() -> None:
    async def main(sim: heisenloop.Simulation) -> int:
        sim.add_nodes(3)
        nemesis = sim.nemesis(
            faults=("partition", "crash", "pause", "clog", "clock"),
            interval=(0.1, 0.3),
            duration=(0.1, 0.5),
        )
        await asyncio.sleep(30)
        nemesis.stop()
        await asyncio.sleep(0)
        nodes = sim.nodes.values()
        assert all(node.up for node in nodes)
        assert all(node.clock_offset == 0 and node.clock_drift == 0 for node in nodes)
        assert sim.network.reachable("n1", "n2")
        return nemesis.faults_injected

    sim = heisenloop.Simulation(seed=4)
    assert sim.run(main) > 20
    kinds = {event.kind for event in sim.trace.events}
    assert {"node.crash", "node.pause", "node.clock"} <= kinds


def test_nemesis_rejects_unknown_faults() -> None:
    async def main(sim: heisenloop.Simulation) -> None:
        with pytest.raises(ValueError):
            sim.nemesis(faults=("meteor",))

    heisenloop.run(main)
