"""The nemesis: a seeded adversary that keeps breaking things while you work.

The name and the idea come from Jepsen.  A nemesis runs as a background task
of the test driver and, at random intervals, picks a fault -- partition a
random split of the cluster, crash a node and reboot it later, freeze a node
(GC pause), clog a link, or make a node's clock lie -- then undoes it after a
random duration.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterable, Sequence
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from ._node import Node
    from ._sim import Simulation

__all__ = ["FAULTS", "Nemesis"]

FAULTS = ("partition", "crash", "pause", "clog", "clock")


def _uniform(rng: Any, bounds: tuple[float, float]) -> float:
    lo, hi = bounds
    return lo + (hi - lo) * rng.random()


class Nemesis:
    """Inject random faults into a simulation until stopped.

    Parameters
    ----------
    nodes:
        Names of the nodes to torment (default: every node at start time).
    faults:
        Any subset of ``("partition", "crash", "pause", "clog", "clock")``.
    interval:
        Seconds of calm between two faults, drawn uniformly from the range.
    duration:
        How long each fault lasts, drawn uniformly from the range.
    hard_crash_probability:
        Chance that a crash is a power failure (peers get no reset, unsynced
        writes are lost) instead of a process crash.
    max_down:
        At most this many nodes are crashed at the same time (default: a
        minority, so a majority-quorum system can make progress).
    clock_offset, clock_drift:
        Bounds for the ``"clock"`` fault: the wall clock of a random node is
        stepped by up to ``clock_offset`` seconds either way and its rate
        skewed by up to ``clock_drift``; both are undone afterwards.
    """

    def __init__(
        self,
        sim: Simulation,
        *,
        nodes: Iterable[str] | None = None,
        faults: Sequence[str] = ("partition", "crash", "pause"),
        interval: tuple[float, float] = (0.5, 3.0),
        duration: tuple[float, float] = (0.2, 2.0),
        hard_crash_probability: float = 0.5,
        max_down: int | None = None,
        clock_offset: float = 2.0,
        clock_drift: float = 0.1,
    ) -> None:
        unknown = [f for f in faults if f not in FAULTS]
        if unknown:
            raise ValueError(f"unknown fault(s) {unknown}; choose from {FAULTS}")
        if not faults:
            raise ValueError("at least one fault type is required")
        self.sim = sim
        self.faults = tuple(faults)
        self.interval = interval
        self.duration = duration
        self.hard_crash_probability = hard_crash_probability
        self._names = list(nodes) if nodes is not None else None
        self.max_down = max_down
        self.clock_offset = clock_offset
        self.clock_drift = clock_drift
        self._rng = sim.rng["nemesis"]
        self._task: asyncio.Task[None] | None = None
        self._crashed: dict[str, Node] = {}
        self.faults_injected = 0

    def __repr__(self) -> str:
        return f"<Nemesis faults={self.faults} injected={self.faults_injected}>"

    def _targets(self) -> list[Node]:
        names = self._names if self._names is not None else list(self.sim._nodes)
        return [self.sim.node(n) for n in names]

    def start(self) -> None:
        if self._task is None:
            ctx = self.sim._neutral_context.copy()
            self._task = self.sim.loop.create_task(self._run(), name="nemesis", context=ctx)

    async def _run(self) -> None:
        rng = self._rng
        while True:
            await asyncio.sleep(_uniform(rng, self.interval))
            fault = rng.choice(self.faults)
            self.faults_injected += 1
            await getattr(self, f"_{fault}")()

    async def _partition(self) -> None:
        names = [n.name for n in self._targets()]
        if len(names) < 2:
            return
        self._rng.shuffle(names)
        cut = self._rng.randint(1, len(names) - 1)
        net = self.sim.network
        net.partition(names[:cut], names[cut:])
        try:
            await asyncio.sleep(_uniform(self._rng, self.duration))
        finally:
            net.heal()

    async def _crash(self) -> None:
        targets = self._targets()
        up = [n for n in targets if n.up]
        down = len(targets) - len(up)
        limit = self.max_down if self.max_down is not None else max(1, (len(targets) - 1) // 2)
        if not up or down >= limit:
            return
        node = self._rng.choice(up)
        node.crash(hard=self._rng.random() < self.hard_crash_probability)
        self._crashed[node.name] = node
        await asyncio.sleep(_uniform(self._rng, self.duration))
        self._crashed.pop(node.name, None)
        if not node.up:
            node.start()

    async def _pause(self) -> None:
        up = [n for n in self._targets() if n.up and not n.paused]
        if up:
            self._rng.choice(up).pause(_uniform(self._rng, self.duration))

    async def _clog(self) -> None:
        names = [n.name for n in self._targets()]
        if len(names) < 2:
            return
        a, b = self._rng.sample(names, 2)
        self.sim.network.clog(a, b, _uniform(self._rng, self.duration))

    async def _clock(self) -> None:
        up = [n for n in self._targets() if n.up]
        if not up:
            return
        rng = self._rng
        node = rng.choice(up)
        node.set_clock(
            offset=rng.uniform(-self.clock_offset, self.clock_offset),
            drift=rng.uniform(-self.clock_drift, self.clock_drift),
        )
        try:
            await asyncio.sleep(_uniform(rng, self.duration))
        finally:
            node.set_clock(offset=0.0, drift=0.0)

    def _cancel(self) -> None:
        if self._task is not None and not self._task.done():
            self._task.cancel()

    def stop(self) -> None:
        """Stop injecting faults: heal the network and reboot crashed nodes."""
        self._cancel()
        self.sim.network.heal()
        for node in list(self._crashed.values()):
            if not node.up:
                node.start()
        self._crashed.clear()
