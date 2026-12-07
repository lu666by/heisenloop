"""Patch process-global sources of nondeterminism while a simulation runs.

Inside a simulation:

* ``time.time()``, ``time.monotonic()``, ``time.perf_counter()`` (and the
  ``_ns`` variants) return **virtual** time, including any per-node clock
  skew -- so logging timestamps, TTL caches and lease code all live in the
  simulated world;
* ``time.sleep()`` blocks the loop *in virtual time* (the clock jumps, which
  is exactly what a blocking call does to an event loop) and is recorded in
  the trace as a smell;
* the global :mod:`random` generator is reseeded from the simulation seed;
* ``os.urandom`` (and therefore ``uuid.uuid4()``, ``secrets`` and
  ``random.SystemRandom``) draws from a seeded stream;
* the cyclic garbage collector is paused, because *when* it runs depends on
  allocation history, and finalizers (async generators, futures) would then
  fire at different points in different runs.

Everything is restored when the run ends, even if it fails.
"""

from __future__ import annotations

import contextlib
import gc
import os
import random
import time
from collections.abc import Iterator
from typing import TYPE_CHECKING, Any

from ._context import CURRENT_INCARNATION
from ._rng import derive_seed

if TYPE_CHECKING:
    from ._sim import Simulation

__all__ = ["patched_environment"]

_MONOTONIC_BASE = 10_000.0


@contextlib.contextmanager
def patched_environment(sim: Simulation) -> Iterator[None]:
    if not sim.patch:
        with _gc_paused(sim.disable_gc):
            yield
        return

    loop = sim.loop
    epoch = sim.epoch

    def _skewed() -> tuple[float, float]:
        t = loop._time
        inc = CURRENT_INCARNATION.get()
        if inc is not None:
            node = inc.node
            return node.local_clock(t), node.clock_offset
        return t, 0.0

    def fake_time() -> float:
        t, offset = _skewed()
        return epoch + t + offset

    def fake_time_ns() -> int:
        return round(fake_time() * 1e9)

    def fake_monotonic() -> float:
        return _MONOTONIC_BASE + _skewed()[0]

    def fake_monotonic_ns() -> int:
        return round(fake_monotonic() * 1e9)

    def fake_sleep(seconds: float) -> None:
        if seconds < 0:
            raise ValueError("sleep length must be non-negative")
        sim._blocking_sleep(float(seconds))

    entropy = sim.rng["entropy"]

    def fake_urandom(n: int) -> bytes:
        return entropy.randbytes(n)

    replacements: list[tuple[Any, str, Any]] = [
        (time, "time", fake_time),
        (time, "time_ns", fake_time_ns),
        (time, "monotonic", fake_monotonic),
        (time, "monotonic_ns", fake_monotonic_ns),
        (time, "perf_counter", fake_monotonic),
        (time, "perf_counter_ns", fake_monotonic_ns),
        (time, "sleep", fake_sleep),
        (os, "urandom", fake_urandom),
        (random, "_urandom", fake_urandom),
    ]
    saved = [(obj, name, getattr(obj, name)) for obj, name, _ in replacements if hasattr(obj, name)]
    random_state = random.getstate()
    random.seed(derive_seed(sim.seed, "random-module"))
    try:
        for obj, name, value in replacements:
            if hasattr(obj, name):
                setattr(obj, name, value)
        with _gc_paused(sim.disable_gc):
            yield
    finally:
        for obj, name, value in saved:
            setattr(obj, name, value)
        random.setstate(random_state)


@contextlib.contextmanager
def _gc_paused(enabled: bool) -> Iterator[None]:
    if not enabled or not gc.isenabled():
        yield
        return
    gc.collect()
    gc.disable()
    try:
        yield
    finally:
        gc.enable()
