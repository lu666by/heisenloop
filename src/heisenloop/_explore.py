"""Running many seeds: exploration, the test decorator and determinism checks."""

from __future__ import annotations

import functools
import inspect
import os
import re
import traceback
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from time import perf_counter as _perf_counter
from typing import Any

from ._errors import NondeterminismError
from ._sim import Simulation

__all__ = ["ExploreReport", "SeedFailure", "check_determinism", "explore", "simulate"]

#: Overrides set by the pytest plugin (command line beats environment).
_OVERRIDES: dict[str, Any] = {}


def _env_int(name: str) -> int | None:
    value = os.environ.get(name, "").strip()
    return int(value) if value else None


def _replay_seed() -> int | None:
    seed = _OVERRIDES.get("seed")
    return seed if seed is not None else _env_int("HEISENLOOP_SEED")


def _normalize_dir(value: str | os.PathLike[str] | None) -> str | None:
    """A report directory, or None if *value* switches reports off."""
    if value is None:
        return None
    text = os.fspath(value).strip()
    return None if text.lower() in ("", "0", "off", "none", "false") else text


def _report_dir() -> str | None:
    value = _OVERRIDES.get("report_dir")
    if value is None:
        value = os.environ.get("HEISENLOOP_REPORT_DIR", ".heisenloop")
    return _normalize_dir(value)


def _seed_list(seeds: int | Iterable[int], start: int) -> list[int]:
    replay = _replay_seed()
    if replay is not None:
        return [replay]
    count = _OVERRIDES.get("seeds")
    if count is None:
        count = _env_int("HEISENLOOP_SEEDS")
    if count is not None:
        return list(range(start, start + count))
    if isinstance(seeds, int):
        return list(range(start, start + seeds))
    return [int(s) for s in seeds]


def _slug(text: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", text).strip("_")[:80] or "run"


@dataclass
class SeedFailure:
    """A seed whose run raised an exception."""

    seed: int
    exception: BaseException
    traceback: str
    virtual_time: float
    steps: int
    digest: str
    trace_tail: list[str]
    report_path: str | None = None
    #: ``True`` if a replay reproduced it exactly, ``False`` if the replay
    #: diverged (nondeterminism!), ``None`` if not checked.
    reproducible: bool | None = None

    def __str__(self) -> str:
        head = f"seed {self.seed}: {type(self.exception).__name__}: {self.exception}"
        lines = [head, f"  at virtual time {self.virtual_time:.6f}s after {self.steps} steps"]
        if self.report_path:
            lines.append(f"  report: {self.report_path}")
        if self.reproducible is False:
            lines.append("  WARNING: replaying this seed did not reproduce the failure exactly")
        return "\n".join(lines)


@dataclass
class ExploreReport:
    """What :func:`explore` found."""

    seeds: list[int] = field(default_factory=list)
    failures: list[SeedFailure] = field(default_factory=list)
    wall_time: float = 0.0
    virtual_time: float = 0.0
    steps: int = 0

    @property
    def ok(self) -> bool:
        return not self.failures

    def summary(self) -> str:
        speed = self.virtual_time / self.wall_time if self.wall_time else float("inf")
        verdict = "all passed" if self.ok else f"{len(self.failures)} failing seed(s)"
        text = (
            f"{len(self.seeds)} seed(s) explored in {self.wall_time:.2f}s wall time: {verdict}. "
            f"Simulated {self.virtual_time:.1f}s of virtual time ({speed:,.0f}x real time), "
            f"{self.steps:,} callbacks."
        )
        if self.failures:
            text += "\n" + "\n".join(str(f) for f in self.failures[:10])
        return text

    def raise_first(self) -> None:
        if self.failures:
            raise self.failures[0].exception

    def __str__(self) -> str:
        return self.summary()


def _run_one(
    seed: int, factory: Callable[[Simulation], Any], options: dict[str, Any]
) -> tuple[Simulation, BaseException | None]:
    sim = Simulation(seed, **options)
    try:
        sim.run(factory(sim))
    except (KeyboardInterrupt, SystemExit):
        raise
    except BaseException as exc:
        return sim, exc
    return sim, None


def _verify_replay(
    seed: int,
    factory: Callable[[Simulation], Any],
    options: dict[str, Any],
    first: Simulation,
    exc: BaseException | None,
) -> bool:
    replay, exc2 = _run_one(seed, factory, options)
    same_outcome = type(exc2) is type(exc)
    return same_outcome and replay.trace.digest == first.trace.digest


def _make_factory(target: Any) -> Callable[[Simulation], Any]:
    if inspect.iscoroutine(target):
        raise TypeError(
            "pass an async function (or a callable taking the simulation), not a coroutine "
            "object: every seed needs a fresh coroutine"
        )

    def factory(sim: Simulation) -> Any:
        return sim._make_coroutine(target, (), {})

    return factory


def explore(
    target: Any,
    seeds: int | Iterable[int] = 100,
    *,
    start: int = 0,
    stop_on_failure: bool = True,
    check_determinism: bool = True,
    report_dir: str | os.PathLike[str] | None = None,
    progress: Callable[[int, int, Simulation, BaseException | None], None] | None = None,
    **options: Any,
) -> ExploreReport:
    """Run *target* under many seeds and collect the failures.

    *target* is an async function (taking the simulation, or nothing).
    ``seeds`` is a count (``range(start, start+seeds)``) or an explicit
    iterable.  Failing seeds are replayed once to confirm they are
    deterministic, and an HTML report is written for each if *report_dir*
    is given (``"off"`` also means no reports).
    """
    factory = _make_factory(target)
    directory = _normalize_dir(report_dir)
    report = ExploreReport()
    seed_list = _seed_list(seeds, start)
    started = _perf_counter()
    for i, seed in enumerate(seed_list):
        sim, exc = _run_one(seed, factory, options)
        report.seeds.append(seed)
        report.virtual_time += sim.loop.time()
        report.steps += sim.loop.steps
        if progress is not None:
            progress(i, len(seed_list), sim, exc)
        if exc is None:
            continue
        failure = SeedFailure(
            seed=seed,
            exception=exc,
            traceback="".join(traceback.format_exception(exc)),
            virtual_time=sim.loop.time(),
            steps=sim.loop.steps,
            digest=sim.trace.digest,
            trace_tail=sim.trace.tail(25),
        )
        if directory:
            name = getattr(target, "__name__", "scenario")
            failure.report_path = sim.save_report(
                os.path.join(directory, f"{_slug(name)}-seed{seed}.html")
            )
        if check_determinism:
            failure.reproducible = _verify_replay(seed, factory, options, sim, exc)
        report.failures.append(failure)
        if stop_on_failure:
            break
    report.wall_time = _perf_counter() - started
    return report


def check_determinism(target: Any, *, seed: int = 0, runs: int = 2, **options: Any) -> str:
    """Run one seed *runs* times and check that every run is identical.

    Returns the trace digest.  Raises :class:`NondeterminismError` pointing
    at the first event where two runs diverged.
    """
    factory = _make_factory(target)
    first, exc1 = _run_one(seed, factory, options)
    for _ in range(runs - 1):
        other, exc2 = _run_one(seed, factory, options)
        if other.trace.digest == first.trace.digest and type(exc1) is type(exc2):
            continue
        a, b = first.trace.events, other.trace.events
        index = next(
            (i for i, (x, y) in enumerate(zip(a, b, strict=False)) if x.format() != y.format()),
            min(len(a), len(b)),
        )
        lines = [
            f"seed {seed} is not deterministic: two runs diverged at event #{index}",
            f"  run 1: {a[index].format() if index < len(a) else '<end of trace>'}",
            f"  run 2: {b[index].format() if index < len(b) else '<end of trace>'}",
            f"  outcomes: {type(exc1).__name__ if exc1 else 'ok'} vs "
            f"{type(exc2).__name__ if exc2 else 'ok'}",
            "Common causes: real threads or sockets, time captured before the run started, "
            "state shared between runs (module globals), or iterating over a set -- of objects "
            "(ordered by address) or of strings (salted per process: set PYTHONHASHSEED).",
        ]
        raise NondeterminismError("\n".join(lines))
    return first.trace.digest


def simulate(
    fn: Callable[..., Any] | None = None,
    /,
    *,
    seeds: int | Iterable[int] = 100,
    start: int = 0,
    check_determinism: bool = True,
    **options: Any,
) -> Any:
    """Decorate an ``async def`` test to run it under many seeds.

    ::

        @heisenloop.simulate(seeds=500)
        async def test_failover(sim):
            ...

    The decorated function becomes a plain synchronous function, so it
    works with pytest, unittest or a bare call.  A parameter named ``sim``
    receives the :class:`Simulation`; any other parameters (pytest fixtures)
    are passed through.  On failure the original exception propagates --
    pytest still shows its assertion introspection -- with notes naming the
    seed, the replay command and the HTML report.

    ``HEISENLOOP_SEED=<n>`` (or ``pytest --hl-seed n``) replays one seed;
    ``HEISENLOOP_SEEDS=<n>`` (or ``--hl-seeds n``) changes how many run.
    """

    def decorate(func: Callable[..., Any]) -> Callable[..., Any]:
        if not inspect.iscoroutinefunction(func):
            raise TypeError("@heisenloop.simulate expects an `async def` function")
        sig = inspect.signature(func)
        wants_sim = "sim" in sig.parameters
        public = sig.replace(parameters=[p for p in sig.parameters.values() if p.name != "sim"])

        @functools.wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> None:
            def factory(sim: Simulation) -> Any:
                if wants_sim:
                    return func(*args, sim=sim, **kwargs)
                return func(*args, **kwargs)

            seed_list = _seed_list(seeds, start)
            for index, seed in enumerate(seed_list):
                sim, exc = _run_one(seed, factory, options)
                if exc is None:
                    continue
                _annotate_failure(
                    func, sim, exc, index, len(seed_list), factory, options, check_determinism
                )
                raise exc

        wrapper.__signature__ = public  # type: ignore[attr-defined]
        wrapper.heisenloop_options = {"seeds": seeds, "start": start, **options}  # type: ignore[attr-defined]
        return wrapper

    return decorate(fn) if fn is not None else decorate


def _annotate_failure(
    func: Callable[..., Any],
    sim: Simulation,
    exc: BaseException,
    index: int,
    total: int,
    factory: Callable[[Simulation], Any],
    options: dict[str, Any],
    verify: bool,
) -> None:
    seed = sim.seed
    notes = [f"[heisenloop] failed on seed {seed} ({index + 1} of {total} seed(s) tried)"]
    test_id = os.environ.get("PYTEST_CURRENT_TEST", "").rsplit(" ", 1)[0]
    if test_id:
        notes.append(f"[heisenloop] replay: pytest '{test_id}' --hl-seed {seed}")
    else:
        notes.append(f"[heisenloop] replay: re-run with HEISENLOOP_SEED={seed}")
    directory = _report_dir()
    if directory:
        name = _slug(test_id.split("::")[-1] if test_id else func.__name__)
        try:
            path = sim.save_report(os.path.join(directory, f"{name}-seed{seed}.html"))
            notes.append(f"[heisenloop] report: {os.path.abspath(path)}")
        except OSError as err:  # pragma: no cover - read-only file systems
            notes.append(f"[heisenloop] could not write report: {err}")
    if verify:
        if _verify_replay(seed, factory, options, sim, exc):
            notes.append("[heisenloop] determinism: replay reproduced the failure exactly")
        else:
            notes.append(
                "[heisenloop] WARNING: replaying this seed did NOT reproduce the same run -- "
                "something nondeterministic leaked in (see heisenloop.check_determinism)"
            )
    tail = sim.trace.tail(12)
    if tail:
        notes.append("[heisenloop] last events:\n  " + "\n  ".join(tail))
    for note in notes:
        exc.add_note(note)
