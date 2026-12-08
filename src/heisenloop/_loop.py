# mypy: disable-error-code="override, attr-defined"
"""A deterministic, virtual-time implementation of the asyncio event loop.

The loop is a drop-in :class:`asyncio.AbstractEventLoop`.  Unmodified asyncio
code (``asyncio.sleep``, ``asyncio.timeout``, ``TaskGroup``, locks, queues,
streams, protocols, ...) runs on it, but:

* **time is virtual** -- when nothing is runnable, the clock jumps straight
  to the next timer, so ``await asyncio.sleep(3600)`` finishes instantly;
* **execution is a pure function of the seed** -- there are no threads, no
  sockets and no wall clock, and every choice the loop makes (timer
  tie-breaking, optional schedule shuffling) is drawn from a seeded RNG;
* **failures are explained** -- a run that can never finish raises
  :class:`~heisenloop.Deadlock` listing what every task is waiting for,
  instead of hanging your CI job.

The ready queue is FIFO by default, exactly like CPython's loop.  Real
interleavings in asyncio programs come from I/O timing, which the simulated
network randomizes; see ``docs/design.md`` for why we do not reorder
``call_soon`` callbacks unless you ask for ``scheduler="random"``.
"""

from __future__ import annotations

import asyncio
import collections
import heapq
import itertools
import logging
import math
import os
import random
import sys
import threading
import weakref
from asyncio import events, futures, tasks
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

from ._context import incarnation_of
from ._errors import (
    Deadlock,
    NondeterminismError,
    NotSimulated,
    SimulationLimitExceeded,
    UnhandledError,
)
from ._rng import derive_seed

if TYPE_CHECKING:
    from ._sim import Simulation

__all__ = ["SCHEDULERS", "SimLoop", "describe_task"]

logger = logging.getLogger("heisenloop")

SCHEDULERS = ("fifo", "random")

#: Exceptions that are an expected part of life under fault injection.  When
#: a background task dies with one of these, strict mode records it in the
#: trace instead of failing the run.
_TOLERATED = (ConnectionError, TimeoutError)


class _Handle(asyncio.Handle):
    __slots__ = ("_inc",)


class _TimerHandle(asyncio.TimerHandle):
    __slots__ = ("_inc",)


def _run_until_complete_cb(fut: asyncio.Future[Any]) -> None:
    if not fut.cancelled():
        exc = fut.exception()
        if isinstance(exc, (SystemExit, KeyboardInterrupt)):
            return
    futures._get_loop(fut).stop()


def _future_label(fut: asyncio.Future[Any]) -> str:
    if isinstance(fut, asyncio.Task):
        return f"task {fut.get_name()!r}"
    return "a Future"


def describe_task(task: asyncio.Task[Any]) -> str:
    """Describe where *task* is suspended, innermost frame last."""
    parts: list[str] = []
    obj: Any = task.get_coro()
    for _ in range(64):
        if obj is None:
            break
        frame = (
            getattr(obj, "cr_frame", None)
            or getattr(obj, "gi_frame", None)
            or getattr(obj, "ag_frame", None)
        )
        if frame is not None:
            code = frame.f_code
            parts.append(
                f"{code.co_name}() at {os.path.basename(code.co_filename)}:{frame.f_lineno}"
            )
        nxt = getattr(obj, "cr_await", None)
        if nxt is None:
            nxt = getattr(obj, "gi_yieldfrom", None)
        if nxt is None:
            nxt = getattr(obj, "ag_await", None)
        if isinstance(nxt, asyncio.Future):
            parts.append(f"waiting for {_future_label(nxt)}")
            break
        obj = nxt
    return " -> ".join(parts) if parts else repr(task)


class SimLoop(asyncio.AbstractEventLoop):
    """A seeded, single-threaded asyncio event loop running on virtual time.

    You rarely create one directly: :class:`heisenloop.Simulation` owns a
    loop together with the simulated network, nodes and disks.  A bare
    ``SimLoop`` is still useful for fast, deterministic unit tests of
    timeout-heavy code::

        loop = SimLoop(seed=1)
        loop.run_until_complete(main())   # asyncio.sleep(...) is instant
        loop.close()
    """

    slow_callback_duration = 0.1

    def __init__(
        self,
        *,
        seed: int = 0,
        sim: Simulation | None = None,
        scheduler: str = "fifo",
        randomize_ties: bool = True,
        timer_jitter: float = 0.0,
        max_steps: int | None = None,
        max_time: float | None = None,
        strict: bool = True,
    ) -> None:
        if scheduler not in SCHEDULERS:
            raise ValueError(f"scheduler must be one of {SCHEDULERS}, got {scheduler!r}")
        if timer_jitter < 0:
            raise ValueError("timer_jitter must be >= 0")
        self.seed = int(seed)
        self._sim = sim
        self._sched_rng = random.Random(derive_seed(self.seed, "loop.scheduler"))
        self._timer_rng = random.Random(derive_seed(self.seed, "loop.timers"))
        self._scheduler = scheduler
        self._randomize_ties = randomize_ties
        self._timer_jitter = float(timer_jitter)
        self._max_steps = max_steps
        self._max_time = max_time
        self._strict = strict

        self._time = 0.0
        self._ready: collections.deque[asyncio.Handle] = collections.deque()
        self._timers: list[tuple[float, float, int, _TimerHandle]] = []
        self._timer_seq = itertools.count()
        self._cancelled_timers = 0
        self._steps = 0
        self._dropped = 0

        self._stopping = False
        self._closed = False
        self._shutting_down = False
        self._thread_id: int | None = None
        self._debug = False
        self._exception_handler: Callable[[Any, dict[str, Any]], object] | None = None
        self._task_factory: Any = None
        self._default_executor: Any = None
        self._task_seq = itertools.count(1)
        self._task_order: weakref.WeakKeyDictionary[asyncio.Task[Any], int] = (
            weakref.WeakKeyDictionary()
        )
        self._task_inc: weakref.WeakKeyDictionary[asyncio.Task[Any], Any] = (
            weakref.WeakKeyDictionary()
        )
        self._asyncgens: weakref.WeakKeyDictionary[Any, int] = weakref.WeakKeyDictionary()
        self._asyncgen_seq = itertools.count()
        self._asyncgens_shutdown_called = False
        self._pending_error: BaseException | None = None
        #: Every context passed to the exception handler, in order.
        self.unhandled: list[dict[str, Any]] = []

    # ------------------------------------------------------------------ info
    def __repr__(self) -> str:
        return (
            f"<SimLoop seed={self.seed} t={self._time:.6f} steps={self._steps} "
            f"running={self.is_running()} closed={self._closed}>"
        )

    @property
    def steps(self) -> int:
        """Number of callbacks executed so far."""
        return self._steps

    @property
    def dropped_callbacks(self) -> int:
        """Callbacks discarded because their node incarnation crashed."""
        return self._dropped

    # ------------------------------------------------------------ clock
    def time(self) -> float:
        return self._time

    def _advance(self, seconds: float) -> None:
        """Advance the clock from inside a callback (a blocking call)."""
        if seconds < 0:
            raise ValueError("cannot move virtual time backwards")
        self._time += seconds

    # ------------------------------------------------------ run / stop
    def _check_closed(self) -> None:
        if self._closed:
            raise RuntimeError("Event loop is closed")

    def _check_running(self) -> None:
        if self.is_running():
            raise RuntimeError("This event loop is already running")
        if events._get_running_loop() is not None:
            raise RuntimeError(
                "Cannot run a heisenloop simulation while another event loop is running "
                "(write the test as a plain `def`, or use @heisenloop.simulate)"
            )

    def run_forever(self) -> None:
        self._check_closed()
        self._check_running()
        old_agen_hooks = sys.get_asyncgen_hooks()
        self._thread_id = threading.get_ident()
        sys.set_asyncgen_hooks(
            firstiter=self._asyncgen_firstiter_hook, finalizer=self._asyncgen_finalizer_hook
        )
        events._set_running_loop(self)
        try:
            while True:
                self._run_once()
                if self._stopping:
                    break
        finally:
            self._stopping = False
            self._thread_id = None
            events._set_running_loop(None)
            sys.set_asyncgen_hooks(*old_agen_hooks)

    def run_until_complete(self, future: Any) -> Any:
        self._check_closed()
        self._check_running()
        new_task = not futures.isfuture(future)
        future = tasks.ensure_future(future, loop=self)
        if new_task:
            future._log_destroy_pending = False
        future.add_done_callback(_run_until_complete_cb)
        try:
            self.run_forever()
        except BaseException:
            if new_task and future.done() and not future.cancelled():
                future.exception()
            raise
        finally:
            future.remove_done_callback(_run_until_complete_cb)
        if not future.done():
            raise RuntimeError("Event loop stopped before Future completed.")
        return future.result()

    def stop(self) -> None:
        self._stopping = True

    def is_running(self) -> bool:
        return self._thread_id is not None

    def is_closed(self) -> bool:
        return self._closed

    def close(self) -> None:
        if self.is_running():
            raise RuntimeError("Cannot close a running event loop")
        if self._closed:
            return
        self._closed = True
        self._ready.clear()
        self._timers.clear()

    async def shutdown_asyncgens(self) -> None:
        self._asyncgens_shutdown_called = True
        if not len(self._asyncgens):
            return
        closing = [agen for agen, _ in sorted(self._asyncgens.items(), key=lambda kv: kv[1])]
        self._asyncgens.clear()
        results = await tasks.gather(*[ag.aclose() for ag in closing], return_exceptions=True)
        for result, agen in zip(results, closing, strict=True):
            if isinstance(result, Exception):
                self.call_exception_handler(
                    {
                        "message": f"an error occurred during closing of asynchronous generator {agen!r}",
                        "exception": result,
                        "asyncgen": agen,
                    }
                )

    async def shutdown_default_executor(self, timeout: float | None = None) -> None:
        return None

    def _asyncgen_firstiter_hook(self, agen: Any) -> None:
        self._asyncgens[agen] = next(self._asyncgen_seq)

    def _asyncgen_finalizer_hook(self, agen: Any) -> None:
        self._asyncgens.pop(agen, None)
        if not self._closed:
            self.call_soon(self.create_task, agen.aclose())

    # ------------------------------------------------------- the core
    def _run_once(self) -> None:
        if self._pending_error is not None:
            err, self._pending_error = self._pending_error, None
            raise err
        ready = self._ready
        timers = self._timers
        if not ready:
            while timers and timers[0][3]._cancelled:
                heapq.heappop(timers)[3]._scheduled = False
                self._cancelled_timers = max(0, self._cancelled_timers - 1)
            if not timers:
                if self._stopping:
                    return
                raise Deadlock(self._deadlock_message())
            when = timers[0][0]
            if when > self._time:
                if self._max_time is not None and when > self._max_time:
                    raise SimulationLimitExceeded(
                        f"virtual time limit exceeded: next timer at t={when:.6f}s but "
                        f"max_time={self._max_time}s (raise max_time if this is expected)"
                    )
                self._time = when

        now = self._time
        while timers and timers[0][0] <= now:
            timer = heapq.heappop(timers)[3]
            timer._scheduled = False
            if timer._cancelled:
                self._cancelled_timers = max(0, self._cancelled_timers - 1)
                continue
            ready.append(timer)
        if self._cancelled_timers > 512 and self._cancelled_timers * 2 > len(timers):
            self._compact_timers()

        ntodo = len(ready)
        if self._scheduler == "random" and ntodo > 1:
            batch = [ready.popleft() for _ in range(ntodo)]
            self._sched_rng.shuffle(batch)
            ready.extendleft(reversed(batch))

        for _ in range(ntodo):
            handle = ready.popleft()
            if handle._cancelled:
                continue
            inc = getattr(handle, "_inc", None)
            if inc is not None:
                if not inc.alive:
                    self._dropped += 1
                    continue
                node = inc.node
                if node._paused_until > now:
                    node._deferred.append(handle)
                    continue
            self._steps += 1
            if self._max_steps is not None and self._steps > self._max_steps:
                raise SimulationLimitExceeded(
                    f"step limit exceeded: {self._max_steps} callbacks executed by "
                    f"t={self._time:.6f}s (busy loop without awaiting real time?)"
                )
            handle._run()
            # A handle runs once.  Drop its callback now: an exception raised
            # inside it keeps this frame alive through its traceback, and the
            # cycle task -> exception -> frames -> handle -> task would keep a
            # failed task from ever being collected (the GC is off) -- so
            # "Task exception was never retrieved" would never be reported.
            handle._callback = handle._args = None  # type: ignore[assignment]
            if self._pending_error is not None:
                err, self._pending_error = self._pending_error, None
                raise err

    def _compact_timers(self) -> None:
        live = []
        for entry in self._timers:
            if entry[3]._cancelled:
                entry[3]._scheduled = False
            else:
                live.append(entry)
        heapq.heapify(live)
        self._timers = live
        self._cancelled_timers = 0

    def _resume_deferred(self, handles: list[asyncio.Handle]) -> None:
        """Make callbacks deferred by a node pause runnable again, in order."""
        self._ready.extend(handles)

    # ------------------------------------------------------ scheduling
    def call_soon(
        self, callback: Callable[..., object], *args: Any, context: Any = None
    ) -> asyncio.Handle:
        self._check_closed()
        handle = _Handle(callback, args, self, context)
        inc = incarnation_of(context)
        handle._inc = inc
        if inc is not None and not inc.alive:
            self._dropped += 1
            handle.cancel()
            return handle
        self._ready.append(handle)
        return handle

    def call_soon_threadsafe(
        self, callback: Callable[..., object], *args: Any, context: Any = None
    ) -> asyncio.Handle:
        if self._thread_id is not None and threading.get_ident() != self._thread_id:
            err = NondeterminismError(
                f"call_soon_threadsafe({callback!r}) was called from thread "
                f"{threading.current_thread().name!r}; real threads are not deterministic "
                "and cannot take part in a simulation (typically a library doing real I/O "
                "on a background thread, such as an aiodns resolver)"
            )
            # The thread that called us usually swallows the exception, and the
            # simulation would then just hang until some timeout fires.  Fail
            # the run itself instead.
            if self._pending_error is None:
                self._pending_error = err
            raise err
        return self.call_soon(callback, *args, context=context)

    def call_later(
        self, delay: float, callback: Callable[..., object], *args: Any, context: Any = None
    ) -> asyncio.TimerHandle:
        if delay is None:
            raise TypeError("delay must not be None")
        return self.call_at(self._time + delay, callback, *args, context=context)

    def call_at(
        self, when: float, callback: Callable[..., object], *args: Any, context: Any = None
    ) -> asyncio.TimerHandle:
        if when is None:
            raise TypeError("when cannot be None")
        if math.isnan(when):
            raise ValueError("when cannot be NaN")
        self._check_closed()
        if self._timer_jitter:
            # asyncio only promises that timers never fire *early*; firing a
            # little late is legal and shakes out timeout races.
            when += self._timer_rng.random() * self._timer_jitter
        return self._schedule_timer(when, callback, args, context)

    def _call_at_internal(
        self, when: float, callback: Callable[..., object], *args: Any, context: Any = None
    ) -> asyncio.TimerHandle:
        """Schedule a timer at an exact time (no jitter), for simulator internals."""
        self._check_closed()
        return self._schedule_timer(when, callback, args, context)

    def _schedule_timer(
        self, when: float, callback: Callable[..., object], args: tuple[Any, ...], context: Any
    ) -> asyncio.TimerHandle:
        timer = _TimerHandle(when, callback, args, self, context)
        inc = incarnation_of(context)
        timer._inc = inc
        if inc is not None and not inc.alive:
            self._dropped += 1
            timer.cancel()
            return timer
        # Ties between timers due at the same instant are broken randomly:
        # asyncio makes no ordering promise for them, so every order is fair game.
        tie = self._sched_rng.random() if self._randomize_ties else 0.0
        heapq.heappush(self._timers, (when, tie, next(self._timer_seq), timer))
        timer._scheduled = True
        return timer

    def _timer_handle_cancelled(self, handle: asyncio.TimerHandle) -> None:
        if handle._scheduled:
            self._cancelled_timers += 1

    # ------------------------------------------------- futures & tasks
    def create_future(self) -> asyncio.Future[Any]:
        return futures.Future(loop=self)

    def create_task(self, coro: Any, **kwargs: Any) -> asyncio.Task[Any]:
        self._check_closed()
        seq = next(self._task_seq)
        if kwargs.get("name") is None:
            # asyncio's default names come from a process-global counter,
            # which would differ between two runs of the same seed.
            kwargs["name"] = f"Task-{seq}"
        if self._task_factory is not None:
            name = kwargs.pop("name")
            task = self._task_factory(self, coro, **kwargs)
            task.set_name(name)
        else:
            task = tasks.Task(coro, loop=self, **kwargs)
        self._task_order[task] = seq
        inc = incarnation_of(kwargs.get("context"))
        if inc is not None:
            inc.tasks[seq] = task
            self._task_inc[task] = inc
        return task

    def set_task_factory(self, factory: Any) -> None:
        if factory is not None and not callable(factory):
            raise TypeError("task factory must be a callable or None")
        self._task_factory = factory

    def get_task_factory(self) -> Any:
        return self._task_factory

    def _ordered_tasks(self) -> list[asyncio.Task[Any]]:
        """All tasks of this loop that are still alive, oldest first."""
        order = self._task_order
        unknown = 1 << 62
        return sorted(asyncio.all_tasks(self), key=lambda t: (order.get(t, unknown), t.get_name()))

    def _deadlock_message(self) -> str:
        pending = [t for t in self._ordered_tasks() if not t.done()]
        if self._sim is not None:
            pending = [t for t in pending if self._sim._task_is_alive(t)]
        lines = [
            f"deadlock at t={self._time:.6f}s after {self._steps} steps: nothing is "
            f"runnable and no timer is scheduled, but {len(pending)} task(s) are still waiting:"
        ]
        for task in pending[:25]:
            owner = self._sim._task_owner(task) if self._sim is not None else "loop"
            lines.append(f"  - {task.get_name()} [{owner}]: {describe_task(task)}")
        if len(pending) > 25:
            lines.append(f"  ... and {len(pending) - 25} more")
        lines.append(
            "In production this would hang forever. Typical causes: a lost message with no "
            "retry/timeout, a peer that crashed while we wait for its reply, or a lock that "
            "is never released."
        )
        return "\n".join(lines)

    # ------------------------------------------------------- executors
    def run_in_executor(self, executor: Any, func: Callable[..., Any], *args: Any) -> Any:
        """Run *func* inline on the loop (deterministically) instead of in a thread."""
        self._check_closed()
        fut = self.create_future()

        def _call() -> None:
            if fut.cancelled():
                return
            try:
                result = func(*args)
            except (SystemExit, KeyboardInterrupt):
                raise
            except BaseException as exc:
                fut.set_exception(exc)
            else:
                fut.set_result(result)

        self.call_soon(_call)
        return fut

    def set_default_executor(self, executor: Any) -> None:
        self._default_executor = executor

    # -------------------------------------------------- error handling
    def get_exception_handler(self) -> Any:
        return self._exception_handler

    def set_exception_handler(self, handler: Any) -> None:
        if handler is not None and not callable(handler):
            raise TypeError(f"A callable object or None is expected, got {handler!r}")
        self._exception_handler = handler

    def default_exception_handler(self, context: dict[str, Any]) -> None:
        message = context.get("message") or "Unhandled exception in event loop"
        exc = context.get("exception")
        logger.debug("%s: %r", message, exc)

    def call_exception_handler(self, context: dict[str, Any]) -> None:
        self.unhandled.append(context)
        if self._sim is not None:
            self._sim._record_unhandled(context)
        if self._exception_handler is None:
            self.default_exception_handler(context)
        else:
            try:
                self._exception_handler(self, context)
            except (SystemExit, KeyboardInterrupt):
                raise
            except BaseException as exc:  # pragma: no cover - mirrors asyncio
                self.default_exception_handler(
                    {"message": "Unhandled error in exception handler", "exception": exc}
                )
        self._maybe_fail(context)

    def _maybe_fail(self, context: dict[str, Any]) -> None:
        if not self._strict or self._closed or self._shutting_down or self._pending_error:
            return
        exc = context.get("exception")
        if isinstance(exc, _TOLERATED):
            return
        message = context.get("message") or "unhandled error"
        err = UnhandledError(
            f"{message}: {exc!r} (raised in a callback or a task nobody awaited; "
            f"pass strict=False to only record it)"
            if exc is not None
            else message
        )
        err.__cause__ = exc
        self._pending_error = err

    def get_debug(self) -> bool:
        return self._debug

    def set_debug(self, enabled: bool) -> None:
        self._debug = enabled

    # ------------------------------------------------------- networking
    def _network(self) -> Any:
        if self._sim is None:
            raise NotSimulated(
                "networking needs a heisenloop.Simulation (a bare SimLoop has no network)"
            )
        return self._sim.network

    async def getaddrinfo(
        self,
        host: Any,
        port: Any,
        *,
        family: int = 0,
        type: int = 0,
        proto: int = 0,
        flags: int = 0,
    ) -> list[tuple[Any, ...]]:
        return self._network().getaddrinfo(host, port, family, type, proto, flags)

    async def getnameinfo(self, sockaddr: Any, flags: int = 0) -> tuple[str, str]:
        return self._network().getnameinfo(sockaddr, flags)

    async def create_connection(
        self,
        protocol_factory: Callable[[], asyncio.BaseProtocol],
        host: str | None = None,
        port: int | None = None,
        *,
        ssl: Any = None,
        sock: Any = None,
        local_addr: Any = None,
        **kwargs: Any,
    ) -> tuple[asyncio.Transport, asyncio.BaseProtocol]:
        if ssl:
            raise NotSimulated("TLS is not simulated: connect without ssl= inside a simulation")
        if sock is not None:
            if host is not None or port is not None:
                raise ValueError("host/port and sock can not be specified at the same time")
            return self._network().adopt_socket(sock, protocol_factory)
        return await self._network().connect(protocol_factory, host, port, local_addr=local_addr)

    async def sock_connect(self, sock: Any, address: Any) -> None:
        """Simulated TCP handshake for a raw socket (aiohttp connects this way).

        The socket itself is never connected; hand it to
        ``create_connection(sock=...)`` to get a simulated transport.
        """
        await self._network().connect_socket(sock, address)

    async def create_server(
        self,
        protocol_factory: Callable[[], asyncio.BaseProtocol],
        host: Any = None,
        port: int | None = None,
        *,
        sock: Any = None,
        ssl: Any = None,
        start_serving: bool = True,
        **kwargs: Any,
    ) -> asyncio.AbstractServer:
        if ssl:
            raise NotSimulated("TLS is not simulated: serve without ssl= inside a simulation")
        if sock is not None:
            raise NotSimulated("create_server(sock=...) is not supported in a simulation")
        return await self._network().listen(
            protocol_factory, host, port, start_serving=start_serving
        )

    async def create_datagram_endpoint(
        self,
        protocol_factory: Callable[[], asyncio.BaseProtocol],
        local_addr: Any = None,
        remote_addr: Any = None,
        *,
        sock: Any = None,
        **kwargs: Any,
    ) -> tuple[asyncio.DatagramTransport, asyncio.BaseProtocol]:
        if sock is not None:
            raise NotSimulated("create_datagram_endpoint(sock=...) is not supported")
        return await self._network().datagram_endpoint(protocol_factory, local_addr, remote_addr)


def _unsupported(name: str, reason: str) -> Callable[..., Any]:
    def method(self: SimLoop, *args: Any, **kwargs: Any) -> Any:
        raise NotSimulated(
            f"loop.{name}() is not available inside a heisenloop simulation: {reason}"
        )

    method.__name__ = name
    method.__qualname__ = f"SimLoop.{name}"
    return method


for _name, _reason in {
    "add_reader": "there are no real file descriptors",
    "remove_reader": "there are no real file descriptors",
    "add_writer": "there are no real file descriptors",
    "remove_writer": "there are no real file descriptors",
    "sock_recv": "use asyncio streams or protocols instead of raw sockets",
    "sock_recv_into": "use asyncio streams or protocols instead of raw sockets",
    "sock_recvfrom": "use asyncio streams or protocols instead of raw sockets",
    "sock_recvfrom_into": "use asyncio streams or protocols instead of raw sockets",
    "sock_sendall": "use asyncio streams or protocols instead of raw sockets",
    "sock_sendto": "use asyncio streams or protocols instead of raw sockets",
    "sock_accept": "use asyncio streams or protocols instead of raw sockets",
    "sock_sendfile": "there are no real files or sockets",
    "sendfile": "there are no real files or sockets",
    "start_tls": "TLS is not simulated",
    "create_unix_connection": "only TCP/UDP-style addressing is simulated",
    "create_unix_server": "only TCP/UDP-style addressing is simulated",
    "connect_accepted_socket": "there are no real sockets",
    "connect_read_pipe": "real pipes are not deterministic",
    "connect_write_pipe": "real pipes are not deterministic",
    "subprocess_shell": "real processes are not deterministic",
    "subprocess_exec": "real processes are not deterministic",
    "add_signal_handler": "signals are not simulated",
    "remove_signal_handler": "signals are not simulated",
}.items():
    setattr(SimLoop, _name, _unsupported(_name, _reason))
del _name, _reason
