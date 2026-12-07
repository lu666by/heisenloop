"""Simulated machines ("nodes") and their lifecycle: start, crash, restart, pause."""

from __future__ import annotations

import asyncio
import contextvars
import inspect
import weakref
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any

from ._context import CURRENT_INCARNATION
from ._disk import SimDisk

if TYPE_CHECKING:
    from ._sim import Simulation

__all__ = ["Incarnation", "Node"]

NodeMain = Callable[..., Awaitable[Any]]


class Incarnation:
    """One boot of a node: from :meth:`Node.start` until the next crash.

    Every callback that runs on behalf of the node carries a reference to
    its incarnation.  Crashing the node flips :attr:`alive` to ``False`` and
    the loop silently discards everything that incarnation had scheduled.
    """

    __slots__ = ("__weakref__", "alive", "context", "node", "number", "tasks")

    def __init__(self, node: Node, number: int) -> None:
        self.node = node
        self.number = number
        self.alive = True
        ctx = contextvars.Context()
        ctx.run(CURRENT_INCARNATION.set, self)
        self.context = ctx
        self.tasks: weakref.WeakValueDictionary[int, asyncio.Task[Any]] = (
            weakref.WeakValueDictionary()
        )

    def __repr__(self) -> str:
        state = "alive" if self.alive else "dead"
        return f"<Incarnation {self.node.name}#{self.number} {state}>"


def _invoke_entry(fn: Any, node: Node, args: tuple[Any, ...]) -> Any:
    """Call a node entry point, passing the node if the function wants it."""
    if inspect.iscoroutine(fn):
        if args:
            raise TypeError("cannot pass arguments to an already-created coroutine")
        return fn
    if args:
        return fn(*args)
    try:
        params = [
            p
            for p in inspect.signature(fn).parameters.values()
            if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD)
            and p.default is inspect.Parameter.empty
        ]
    except (TypeError, ValueError):  # builtins / C callables
        params = []
    return fn(node) if params else fn()


class Node:
    """A simulated machine with an address, a disk and a crash button.

    Code runs "on" a node when it was started by :meth:`start` or
    :meth:`spawn` (and every task those create inherits the node).  Nodes
    talk to each other only through the simulated network, using plain
    ``asyncio.open_connection`` / ``asyncio.start_server`` / datagram
    endpoints -- no special API is needed in the code under test.
    """

    def __init__(self, sim: Simulation, name: str, ip: str, main: NodeMain | None) -> None:
        self.sim = sim
        self.name = name
        self.ip = ip
        self.main = main
        self.disk = SimDisk(self)
        self.incarnation: Incarnation | None = None
        self._boots = 0
        self.crashes = 0
        self._paused_until = float("-inf")
        self._deferred: list[asyncio.Handle] = []
        #: Wall-clock offset (seconds) seen by ``time.time()`` on this node.
        self.clock_offset = 0.0
        #: Relative clock rate error, e.g. ``0.001`` = runs 0.1% fast.
        self.clock_drift = 0.0
        self._clock_base = 0.0  # local clock reading at true time _clock_anchor
        self._clock_anchor = 0.0
        self._ephemeral = 49152

    def __repr__(self) -> str:
        state = "up" if self.up else "down"
        if self.paused:
            state += ",paused"
        return f"<Node {self.name} {self.ip} {state} boots={self._boots}>"

    # ----------------------------------------------------------- state
    @property
    def up(self) -> bool:
        inc = self.incarnation
        return inc is not None and inc.alive

    @property
    def paused(self) -> bool:
        return self._paused_until > self.sim.loop.time()

    @property
    def boots(self) -> int:
        return self._boots

    # ------------------------------------------------------- lifecycle
    def start(self) -> Incarnation:
        """Boot the node (a new incarnation) and run its ``main`` coroutine."""
        if self.up:
            raise RuntimeError(f"node {self.name!r} is already up")
        self._boots += 1
        inc = Incarnation(self, self._boots)
        self.incarnation = inc
        self.sim.trace.record("node.start", self.name, boot=self._boots)
        if self.main is not None:
            self.spawn(self.main, name=f"{self.name}:main")
        return inc

    def spawn(self, fn: Any, *args: Any, name: str | None = None) -> asyncio.Task[Any]:
        """Run a coroutine (or coroutine function) on this node."""
        inc = self.incarnation
        if inc is None or not inc.alive:
            raise RuntimeError(f"cannot spawn on node {self.name!r}: it is down")
        ctx = inc.context.copy()
        coro = ctx.run(_invoke_entry, fn, self, args)
        return self.sim.loop.create_task(coro, name=name, context=ctx)

    def crash(self, *, hard: bool = False) -> None:
        """Kill the node instantly.

        No ``finally`` block, ``except`` clause or ``__aexit__`` of the dead
        incarnation ever runs again -- exactly like ``kill -9``.

        ``hard=False`` is a *process* crash: the "kernel" survives, so it
        resets the node's TCP connections (peers see
        ``ConnectionResetError``) and file writes already handed to it stay
        in the page cache -- still not durable, but not lost either.

        ``hard=True`` is a *power failure*: peers hear nothing and must rely
        on timeouts, and every write that was not ``fsync``-ed is lost or
        torn (see :class:`~heisenloop.SimDisk`).
        """
        if self is self.sim._driver:
            raise RuntimeError("the test driver cannot crash; crash a node instead")
        inc = self.incarnation
        if inc is None or not inc.alive:
            return
        inc.alive = False
        self.crashes += 1
        self._paused_until = float("-inf")
        self._deferred.clear()
        self.sim.trace.record("node.crash", self.name, boot=inc.number, hard=hard)
        self.sim.network._on_crash(self, inc, hard=hard)
        lost = self.disk._crash(power_loss=hard)
        if lost:
            self.sim.trace.record("disk.lost", self.name, **lost)
        frozen = [task for _, task in sorted(inc.tasks.items()) if not task.done()]
        for task in frozen:
            task._log_destroy_pending = False  # type: ignore[attr-defined]
        self.sim._graveyard.extend(frozen)

    def restart(self, *, hard: bool = False) -> Incarnation:
        """Crash the node (if it is up) and boot it again immediately."""
        self.crash(hard=hard)
        return self.start()

    def pause(self, duration: float) -> None:
        """Freeze the node for *duration* virtual seconds (a GC or VM pause).

        Nothing on the node runs while it is paused, but the rest of the
        world keeps going: leases expire, peers time out, messages queue up.
        """
        if duration <= 0:
            return
        loop = self.sim.loop
        until = loop.time() + duration
        if until <= self._paused_until:
            return
        self._paused_until = until
        self.sim.trace.record("node.pause", self.name, duration=duration)
        loop._call_at_internal(until, self._maybe_resume, context=self.sim._neutral_context)

    def _maybe_resume(self) -> None:
        if self._paused_until > self.sim.loop.time():
            return  # extended by a later pause
        handles, self._deferred = self._deferred, []
        if self.up:
            self.sim.trace.record("node.resume", self.name, deferred=len(handles))
            self.sim.loop._resume_deferred(handles)

    def set_clock(self, *, offset: float | None = None, drift: float | None = None) -> None:
        """Make this node's clocks lie, like a machine with NTP trouble.

        ``offset`` steps the *wall* clock (``time.time()``) to that many
        seconds away from true time -- an NTP step or a bad manual
        ``date -s``.  Monotonic clocks never step.

        ``drift`` sets the rate error from now on: ``0.01`` means both
        ``time.time()`` and ``time.monotonic()`` gain 10 ms per true second.
        Changing it never makes ``time.monotonic()`` jump or go backwards.

        The event loop's own clock (``loop.time()``, and with it
        ``asyncio.sleep``, ``wait_for`` and ``asyncio.timeout``) stays ideal
        and shared: the skew is seen by code that reads the clock functions,
        which is where lease and TTL code usually goes wrong.
        """
        now = self.sim.loop._time
        if drift is not None:
            if drift <= -1.0:
                raise ValueError("drift must be > -1: a clock cannot stop or run backwards")
            self._clock_base = self.local_clock(now)
            self._clock_anchor = now
            self.clock_drift = float(drift)
        if offset is not None:
            self.clock_offset = float(offset)
        self.sim.trace.record(
            "node.clock", self.name, offset=self.clock_offset, drift=self.clock_drift
        )

    def local_clock(self, t: float | None = None) -> float:
        """Seconds this node's clock has counted by true time *t* (default: now)."""
        if t is None:
            t = self.sim.loop._time
        return self._clock_base + (t - self._clock_anchor) * (1.0 + self.clock_drift)

    def _next_port(self) -> int:
        port = self._ephemeral
        self._ephemeral = 49152 + (self._ephemeral - 49152 + 1) % 16384
        return port
