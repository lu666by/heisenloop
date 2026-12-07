"""The Simulation: one seeded world of nodes, a network, disks and a clock."""

from __future__ import annotations

import asyncio
import contextvars
import inspect
import os
import random
import sys
from collections.abc import Coroutine
from time import perf_counter as _perf_counter
from typing import TYPE_CHECKING, Any

from ._context import CURRENT_INCARNATION
from ._errors import HeisenloopError
from ._loop import SimLoop
from ._net import Network
from ._node import Incarnation, Node, NodeMain
from ._patch import patched_environment
from ._rng import RngStreams, derive_seed
from ._trace import Trace
from .lincheck import CheckResult, History, Model
from .lincheck import check as _lincheck

if TYPE_CHECKING:
    from ._nemesis import Nemesis

__all__ = [
    "Simulation",
    "buggify",
    "current",
    "current_node",
    "in_simulation",
    "log",
    "rng",
    "run",
]

#: 2026-01-01T00:00:00Z -- what ``time.time()`` returns at virtual t=0.
DEFAULT_EPOCH = 1_767_225_600.0

#: Chance that a given buggify site is switched on for a whole run.
BUGGIFY_SITE_PROBABILITY = 0.25


class Simulation:
    """A deterministic world: virtual clock, nodes, network, disks, history.

    Everything that happens is a pure function of ``seed``.  Run the same
    seed twice and you get the same execution, event for event -- which is
    what makes a once-in-a-million race condition debuggable.

    Typical use::

        async def scenario(sim: heisenloop.Simulation):
            db = sim.add_node("db", main=kv_server)       # boots at t=0
            ...                                            # drive a workload
            sim.network.partition(["db"], ["client"])      # inject faults
            ...
            sim.check_linearizable(KVModel())             # verify

        heisenloop.run(scenario, seed=7)

    Most options exist to make the world harsher (more bugs found) or to
    switch off a piece of the simulation you cannot use.
    """

    def __init__(
        self,
        seed: int | None = None,
        *,
        network: dict[str, Any] | None = None,
        scheduler: str = "fifo",
        randomize_ties: bool = True,
        timer_jitter: float = 0.0,
        max_time: float | None = 86_400.0,
        max_steps: int | None = 10_000_000,
        strict: bool = True,
        patch: bool = True,
        disable_gc: bool = True,
        torn_writes: bool = True,
        buggify: bool = True,
        trace_limit: int = 200_000,
        epoch: float = DEFAULT_EPOCH,
    ) -> None:
        if seed is None:
            seed = int.from_bytes(os.urandom(4), "big")
        self.seed = int(seed)
        self.rng = RngStreams(self.seed)
        self.epoch = float(epoch)
        self.patch = patch
        self.disable_gc = disable_gc
        self.torn_writes = torn_writes
        self.buggify_enabled = buggify
        self._buggify_sites: dict[str, bool] = {}
        self.loop = SimLoop(  # type: ignore[abstract]
            seed=self.seed,
            sim=self,
            scheduler=scheduler,
            randomize_ties=randomize_ties,
            timer_jitter=timer_jitter,
            max_steps=max_steps,
            max_time=max_time,
            strict=strict,
        )
        self.trace = Trace(self, limit=trace_limit)
        self.network = Network(self, **(network or {}))
        #: Shared operation history for :meth:`check_linearizable`.
        self.history = History(clock=self.loop.time, trace=self.trace)
        self._nodes: dict[str, Node] = {}
        self._addresses: dict[str, Node] = {}
        self._driver: Node | None = None
        self._driver_inc: Incarnation | None = None
        self._neutral_context = contextvars.Context()
        self._graveyard: list[asyncio.Task[Any]] = []
        self._nemeses: list[Nemesis] = []
        self.unhandled_errors: list[dict[str, Any]] = []
        self.lincheck_result: CheckResult | None = None
        self.result: Any = None
        self.error: BaseException | None = None
        self.wall_time = 0.0
        self._ran = False

    def __repr__(self) -> str:
        return (
            f"<Simulation seed={self.seed} t={self.loop.time():.6f}s nodes={list(self._nodes)} "
            f"steps={self.loop.steps}>"
        )

    # ------------------------------------------------------------- nodes
    def add_node(
        self, name: str, main: NodeMain | None = None, *, start: bool = True, ip: str | None = None
    ) -> Node:
        """Create a node.  ``main`` (an async function, optionally taking the
        node) runs at every boot; with ``start=True`` the node boots now."""
        if not name or name == "driver":
            raise ValueError("node name must be non-empty and not 'driver'")
        if name in self._nodes:
            raise ValueError(f"duplicate node name {name!r}")
        if ip is None:
            index = len(self._nodes) + 1
            ip = f"10.0.{index // 250}.{index % 250 + 1}"
        if ip in self._addresses:
            raise ValueError(f"duplicate address {ip!r}")
        node = Node(self, name, ip, main)
        self._nodes[name] = node
        self._addresses[name] = node
        self._addresses[ip] = node
        if start:
            node.start()
        return node

    def add_nodes(
        self, count: int, main: NodeMain | None = None, *, prefix: str = "n", start: bool = True
    ) -> list[Node]:
        """Create ``count`` nodes named ``prefix1 .. prefixN``."""
        return [self.add_node(f"{prefix}{i}", main, start=start) for i in range(1, count + 1)]

    @property
    def nodes(self) -> dict[str, Node]:
        return dict(self._nodes)

    def node(self, name: str) -> Node:
        try:
            return self._nodes[name]
        except KeyError:
            raise KeyError(f"no node named {name!r}") from None

    __getitem__ = node

    def _node_by_name(self, name: str) -> Node:
        if name == "driver":
            self._driver_incarnation()
            assert self._driver is not None
            return self._driver
        return self.node(name)

    def _node_by_address(self, address: str) -> Node | None:
        if address in ("driver",) and self._driver is None:
            self._driver_incarnation()
        return self._addresses.get(address)

    def _all_node_names(self) -> list[str]:
        names = list(self._nodes)
        if self._driver is not None:
            names.append("driver")
        return names

    def _driver_incarnation(self) -> Incarnation:
        """The test driver acts as an always-up pseudo node named ``driver``."""
        if self._driver_inc is None:
            node = Node(self, "driver", "10.0.255.254", None)
            node._boots = 1
            inc = Incarnation(node, 1)
            node.incarnation = inc
            self._driver = node
            self._driver_inc = inc
            self._addresses["driver"] = node
            self._addresses[node.ip] = node
        return self._driver_inc

    def _task_owner(self, task: asyncio.Task[Any]) -> str:
        inc = self.loop._task_inc.get(task)
        if inc is None:
            return "driver"
        return f"{inc.node.name}#{inc.number}"

    def _task_is_alive(self, task: asyncio.Task[Any]) -> bool:
        inc = self.loop._task_inc.get(task)
        return inc is None or inc.alive

    # ---------------------------------------------------- time & chance
    def now(self) -> float:
        """Current virtual time in seconds since the start of the run."""
        return self.loop.time()

    async def sleep(self, seconds: float) -> None:
        await asyncio.sleep(seconds)

    @property
    def random(self) -> random.Random:
        """The seeded random stream reserved for user code."""
        return self.rng["user"]

    def buggify(self, probability: float = 0.25, label: str | None = None) -> bool:
        """Maybe return True -- a deliberate fault-injection point.

        Borrowed from FoundationDB: sprinkle ``if heisenloop.buggify(): ...``
        through *production* code to take rarely exercised paths (slow
        replies, early timeouts, tiny buffers).  Outside a simulation it is
        always False, so it costs nothing in production.

        Like FoundationDB's ``BUGGIFY`` it has two levels.  Each *site* (the
        calling line, or *label*) is switched on for the whole run with
        probability :data:`BUGGIFY_SITE_PROBABILITY`, decided by the seed
        alone; a switched-on site then fires with *probability* on every
        call.  So some runs never take the odd path, and others take it
        again and again -- which is what it takes to reach states that need
        the same rare event several times in a row.
        """
        return self._buggify(probability, label, depth=2)

    def _buggify(self, probability: float, label: str | None, depth: int) -> bool:
        if not self.buggify_enabled:
            return False
        site = label if label is not None else _call_site(depth + 1)
        active = self._buggify_sites.get(site)
        if active is None:
            draw = random.Random(derive_seed(self.seed, "buggify-site", site)).random()
            active = self._buggify_sites[site] = draw < BUGGIFY_SITE_PROBABILITY
        if not active:
            return False
        fired = self.rng["buggify"].random() < probability
        if fired:
            self.trace.record("buggify", _current_node_name(), site=site)
        return fired

    def log(self, message: str, **fields: Any) -> None:
        """Add a user event to the trace (shown in reports and failure output)."""
        self.trace.record("log", _current_node_name(), msg=str(message), **fields)

    def _blocking_sleep(self, seconds: float) -> None:
        self.trace.record("blocking.sleep", _current_node_name(), seconds=seconds)
        self.loop._advance(seconds)

    def _record_unhandled(self, context: dict[str, Any]) -> None:
        exc = context.get("exception")
        self.unhandled_errors.append(context)
        self.trace.record(
            "error",
            _current_node_name(),
            message=str(context.get("message", "")),
            exception=type(exc).__name__ if exc is not None else None,
        )

    # ------------------------------------------------------------ tasks
    def spawn(
        self, coro: Coroutine[Any, Any, Any], *, name: str | None = None
    ) -> asyncio.Task[Any]:
        """Start a background task in the current context (driver or node)."""
        return self.loop.create_task(coro, name=name)

    def nemesis(self, **options: Any) -> Nemesis:
        """Start a seeded fault injector; see :class:`~heisenloop.Nemesis` for options."""
        from ._nemesis import Nemesis

        nemesis = Nemesis(self, **options)
        nemesis.start()
        self._nemeses.append(nemesis)
        return nemesis

    # ----------------------------------------------------- verification
    def check_linearizable(self, model: Model, *, timeout: float | None = 30.0) -> CheckResult:
        """Check ``sim.history`` against *model*; raise if it is not linearizable."""
        result = _lincheck(self.history, model, timeout=timeout)
        self.lincheck_result = result
        self.trace.record("lin.check", None, ok=result.ok, ops=len(self.history))
        result.raise_if_failed()
        return result

    # ---------------------------------------------------------- running
    def run(self, target: Any, /, *args: Any, **kwargs: Any) -> Any:
        """Run *target* to completion inside the simulation and return its result.

        *target* is a coroutine, or an async function that is called with the
        simulation as its first argument if it accepts one more positional
        argument than you passed (``async def scenario(sim): ...``).
        """
        if self._ran:
            raise RuntimeError("a Simulation runs only once; create a new one for each seed")
        self._ran = True
        loop = self.loop
        started = _perf_counter()
        try:
            with patched_environment(self):
                coro = self._make_coroutine(target, args, kwargs)
                main = loop.create_task(coro, name="main")
                outcome = "interrupted"
                try:
                    self.result = loop.run_until_complete(main)
                    outcome = "ok"
                except BaseException as exc:
                    outcome = type(exc).__name__
                    raise
                finally:
                    self._shutdown()
                    # Seal the digest with how and when the run ended, so two
                    # runs that differ only in timing still get different digests.
                    self.trace.record("sim.end", None, outcome=outcome)
        except BaseException as exc:
            self.error = exc
            self._annotate(exc)
            raise
        finally:
            self.wall_time = _perf_counter() - started
            loop.close()
        return self.result

    def _make_coroutine(
        self, target: Any, args: tuple[Any, ...], kwargs: dict[str, Any]
    ) -> Coroutine[Any, Any, Any]:
        if inspect.iscoroutine(target):
            if args or kwargs:
                raise TypeError("cannot pass arguments together with a coroutine object")
            return target
        if not callable(target):
            raise TypeError(f"expected a coroutine or an async callable, got {target!r}")
        try:
            sig = inspect.signature(target)
            positional = [
                p
                for p in sig.parameters.values()
                if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD)
                and p.default is inspect.Parameter.empty
                and p.name not in kwargs
            ]
            wants_sim = len(positional) == len(args) + 1 or (
                "sim" in sig.parameters and "sim" not in kwargs and len(positional) > len(args)
            )
        except (TypeError, ValueError):
            wants_sim = False
        coro = target(self, *args, **kwargs) if wants_sim else target(*args, **kwargs)
        if not inspect.iscoroutine(coro):
            raise TypeError(f"{target!r} did not return a coroutine (is it `async def`?)")
        return coro

    def _shutdown(self) -> None:
        """Cancel what is still running, then freeze whatever refuses to stop."""
        loop = self.loop
        loop._shutting_down = True
        try:
            for nemesis in self._nemeses:
                nemesis._cancel()
            pending = [t for t in loop._ordered_tasks() if not t.done() and self._task_is_alive(t)]
            if pending:
                for task in pending:
                    task.cancel()
                try:
                    loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
                except (HeisenloopError, RuntimeError):
                    pass
            if len(loop._asyncgens):
                try:
                    loop.run_until_complete(loop.shutdown_asyncgens())
                except (HeisenloopError, RuntimeError):
                    pass
        finally:
            leftovers = [t for t in loop._ordered_tasks() if not t.done()]
            leftovers.extend(t for t in self._graveyard if not t.done())
            for task in leftovers:
                task._log_destroy_pending = False  # type: ignore[attr-defined]
                coro = task.get_coro()
                if coro is not None:
                    try:
                        coro.close()
                    except BaseException:
                        pass
            self._graveyard.clear()

    def _annotate(self, exc: BaseException) -> None:
        if getattr(exc, "_heisenloop_seed", None) is not None:
            return
        try:
            exc._heisenloop_seed = self.seed  # type: ignore[attr-defined]
            exc.add_note(
                f"[heisenloop] seed={self.seed}  virtual time={self.loop.time():.6f}s  "
                f"steps={self.loop.steps}  events={self.trace.count}"
            )
        except (AttributeError, TypeError):  # pragma: no cover - exotic exceptions
            pass

    # ---------------------------------------------------------- reports
    def stats(self) -> dict[str, Any]:
        """Numbers about the run: virtual time, speedup, traffic, faults."""
        virtual = self.loop.time()
        return {
            "seed": self.seed,
            "virtual_time": virtual,
            "wall_time": self.wall_time,
            "speedup": (virtual / self.wall_time) if self.wall_time > 0 else float("inf"),
            "steps": self.loop.steps,
            "events": self.trace.count,
            "segments_delivered": self.network.segments_delivered,
            "bytes_delivered": self.network.bytes_delivered,
            "crashes": sum(n.crashes for n in self._nodes.values()),
            "dropped_callbacks": self.loop.dropped_callbacks,
            "digest": self.trace.digest,
        }

    def report_html(self, *, title: str | None = None) -> str:
        """A self-contained HTML report: timeline, history, event log."""
        from ._report import render_html

        return render_html(self, title=title)

    def save_report(self, path: str | os.PathLike[str], *, title: str | None = None) -> str:
        """Write :meth:`report_html` to *path* and return the path."""
        path = os.fspath(path)
        directory = os.path.dirname(path)
        if directory:
            os.makedirs(directory, exist_ok=True)
        with open(path, "w", encoding="utf-8") as f:
            f.write(self.report_html(title=title))
        return path

    def timeline_svg(self) -> str:
        """The timeline of the run as a standalone SVG image."""
        from ._report import render_svg

        return render_svg(self)


# --------------------------------------------------------------------------
# module-level helpers usable from code under test
# --------------------------------------------------------------------------


def _current_node_name() -> str | None:
    inc = CURRENT_INCARNATION.get()
    return inc.node.name if inc is not None else None


def current() -> Simulation:
    """The simulation running the current code (raises outside a simulation)."""
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        raise RuntimeError("not running inside a heisenloop simulation") from None
    sim = getattr(loop, "_sim", None)
    if not isinstance(loop, SimLoop) or sim is None:
        raise RuntimeError("not running inside a heisenloop simulation")
    return sim


def in_simulation() -> bool:
    """True when called from code running inside a heisenloop simulation."""
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return False
    return isinstance(loop, SimLoop) and loop._sim is not None


def current_node() -> Node | None:
    """The node the current code runs on (``None`` for the test driver)."""
    inc = CURRENT_INCARNATION.get()
    return inc.node if inc is not None else None


def buggify(probability: float = 0.25, label: str | None = None) -> bool:
    """Fault-injection point: maybe True inside a simulation, always False outside.

    See :meth:`Simulation.buggify`.
    """
    if not in_simulation():
        return False
    return current()._buggify(probability, label, depth=2)


def _call_site(depth: int) -> str:
    """``file.py:Qual.name:line`` of a caller -- stable across machines."""
    frame = sys._getframe(depth)
    code = frame.f_code
    return f"{os.path.basename(code.co_filename)}:{code.co_qualname}:{frame.f_lineno}"


def log(message: str, **fields: Any) -> None:
    """Record a trace event inside a simulation (no-op outside)."""
    if in_simulation():
        current().log(message, **fields)


def rng() -> random.Random:
    """A seeded random generator inside a simulation; the global one outside."""
    if in_simulation():
        return current().random
    return random._inst


def run(target: Any, /, *args: Any, seed: int | None = 0, **options: Any) -> Any:
    """Run *target* in a fresh :class:`Simulation` and return its result.

    ``heisenloop.run(main())`` is the deterministic, virtual-time analogue of
    ``asyncio.run(main())``.  Pass ``seed=`` to pick the universe; keyword
    *options* configure the :class:`Simulation`.
    """
    return Simulation(seed, **options).run(target, *args)
