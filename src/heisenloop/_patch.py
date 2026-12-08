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
  fire at different points in different runs;
* aiohttp resolves names through ``loop.getaddrinfo()`` (its
  ``ThreadedResolver``) instead of aiodns, which would send real DNS queries
  from a background thread; constructing an ``aiodns.DNSResolver`` raises
  :class:`~heisenloop.NotSimulated`;
* httpcore (under httpx) checks whether an idle pooled connection was closed
  by the server with ``select()`` on its file descriptor; simulated sockets
  have none, so the check asks the simulated connection instead.  It also
  asks sniffio which async library is running, by attempting ``import
  sniffio`` for every lock and event it creates; without sniffio installed
  that failed import scans ``sys.path`` each time, so inside a simulation
  (asyncio, by definition) the answer is given directly.

Everything is restored when the run ends, even if it fails.
"""

from __future__ import annotations

import contextlib
import gc
import importlib
import os
import random
import sys
import time
from collections.abc import Iterator
from typing import TYPE_CHECKING, Any

from ._context import CURRENT_INCARNATION
from ._errors import NotSimulated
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
        *_library_shims(),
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


class _NoRealDNS:
    """Stands in for ``aiodns.DNSResolver`` while a simulation runs."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        raise NotSimulated(
            "aiodns.DNSResolver sends real DNS queries from a background thread, outside "
            "the simulation; resolve with loop.getaddrinfo() instead (for aiohttp: "
            "resolver=aiohttp.ThreadedResolver(), which heisenloop makes the default)"
        )


def _library_shims() -> list[tuple[Any, str, Any]]:
    """Point popular libraries' escape hatches back into the simulation.

    Only libraries that are already imported are touched, so import aiohttp
    and httpx before the simulation starts (a test module's imports are).
    """
    shims: list[tuple[Any, str, Any]] = []
    resolver = sys.modules.get("aiohttp.resolver")
    threaded = getattr(resolver, "ThreadedResolver", None)
    if threaded is not None:
        for name in ("aiohttp.resolver", "aiohttp.connector", "aiohttp"):
            module = sys.modules.get(name)
            if module is not None and hasattr(module, "DefaultResolver"):
                shims.append((module, "DefaultResolver", threaded))
    aiodns = sys.modules.get("aiodns")
    if aiodns is not None and hasattr(aiodns, "DNSResolver"):
        shims.append((aiodns, "DNSResolver", _NoRealDNS))
    if "httpx" in sys.modules or "httpcore" in sys.modules:
        try:  # httpx imports its backend lazily, at the first request
            importlib.import_module("httpcore._backends.anyio")
        except ImportError:
            pass
    backend = sys.modules.get("httpcore._backends.anyio")
    original = getattr(backend, "is_socket_readable", None)
    if original is not None:
        shims.append((backend, "is_socket_readable", _readable_probe(original)))
    sync = sys.modules.get("httpcore._synchronization")
    if getattr(sync, "anyio", None) is not None:  # else keep httpcore's own error
        for name in ("httpcore._synchronization", "httpcore._backends.auto"):
            module = sys.modules.get(name)
            if module is not None and hasattr(module, "current_async_library"):
                shims.append((module, "current_async_library", _asyncio))
    return shims


def _asyncio() -> str:
    return "asyncio"


def _readable_probe(original: Any) -> Any:
    def is_socket_readable(sock: Any) -> bool:
        probe = getattr(sock, "_heisenloop_readable", None)
        return bool(probe()) if probe is not None else bool(original(sock))

    return is_socket_readable


@contextlib.contextmanager
def _gc_paused(enabled: bool) -> Iterator[None]:
    if not enabled or not gc.isenabled():
        yield
        return
    # The collector stays off during the run, so nothing can be finalized at
    # an allocation-dependent moment; this collection only reclaims what the
    # previous run left behind.  That garbage is young, so a collection of
    # the young generations finds it without re-scanning every long-lived
    # object of every imported library -- a full collection costs 10 ms and
    # more per seed once something like aiohttp is loaded.
    gc.collect(1)
    gc.disable()
    try:
        yield
    finally:
        gc.enable()
