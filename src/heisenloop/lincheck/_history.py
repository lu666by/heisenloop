"""Recording concurrent operation histories for linearizability checking."""

from __future__ import annotations

import contextlib
import itertools
import math
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .._trace import Trace

__all__ = ["UNKNOWN", "History", "Operation"]


class _Unknown:
    """Sentinel: the operation's outcome is unknown (timed out, crashed, ...)."""

    _instance: _Unknown | None = None

    def __new__(cls) -> _Unknown:
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __repr__(self) -> str:
        return "?"

    def __reduce__(self) -> str:
        return "UNKNOWN"


UNKNOWN: Any = _Unknown()


def format_input(value: Any) -> str:
    """Render ``("put", "x", 1)`` as ``put('x', 1)``."""
    if isinstance(value, tuple) and value and isinstance(value[0], str):
        return f"{value[0]}({', '.join(repr(a) for a in value[1:])})"
    return repr(value)


@dataclass(slots=True)
class Operation:
    """One client operation: when it was invoked, when (and how) it returned.

    ``call`` and ``ret`` are *logical* timestamps that totally order every
    invocation and completion in the history.  Inside a simulation two events
    can share a virtual time yet still happen one after the other, and using
    the execution order keeps the real-time constraint exact.
    """

    id: int
    client: str
    input: Any
    call: int
    call_time: float
    output: Any = UNKNOWN
    ret: float = math.inf
    ret_time: float | None = None
    status: str = "pending"  # pending | ok | fail | info
    meta: dict[str, Any] = field(default_factory=dict)

    @property
    def completed(self) -> bool:
        return self.status == "ok"

    def describe(self) -> str:
        out = "?" if self.output is UNKNOWN else repr(self.output)
        return f"{self.client}: {format_input(self.input)} -> {out}"


class History:
    """A log of operations performed by concurrent clients.

    Record each operation around the real call::

        op = history.invoke("client-1", ("put", "x", 1))
        try:
            await kv.put("x", 1)
        except TimeoutError:
            history.info(op)      # may or may not have happened
            raise
        else:
            history.ok(op)

    or, equivalently, with the context manager::

        with history.operation("client-1", ("get", "x")) as op:
            op.output = await kv.get("x")

    Status semantics follow Jepsen: ``ok`` = happened with this output,
    ``fail`` = definitely did not happen (it is dropped before checking),
    ``info`` = unknown (it may have taken effect at any point after its
    invocation, or never).
    """

    def __init__(
        self, *, clock: Callable[[], float] | None = None, trace: Trace | None = None
    ) -> None:
        self._ops: list[Operation] = []
        self._ticks = itertools.count(1)
        self._clock = clock or time.monotonic
        self._trace = trace

    def __len__(self) -> int:
        return len(self._ops)

    def __iter__(self) -> Iterator[Operation]:
        return iter(self._ops)

    def __repr__(self) -> str:
        return f"<History {len(self._ops)} operations>"

    def _record(self, kind: str, op: Operation, **data: Any) -> None:
        if self._trace is not None:
            self._trace.record(kind, op.client, op=op.id, input=format_input(op.input), **data)

    def invoke(self, client: Any, input: Any) -> Operation:
        op = Operation(
            id=len(self._ops),
            client=str(client),
            input=input,
            call=next(self._ticks),
            call_time=self._clock(),
        )
        self._ops.append(op)
        self._record("lin.invoke", op)
        return op

    def _complete(self, op: Operation, status: str, output: Any) -> None:
        if op.status != "pending":
            raise ValueError(f"operation {op.id} already completed with status {op.status!r}")
        op.status = status
        op.output = output
        op.ret_time = self._clock()
        op.ret = next(self._ticks) if status == "ok" else math.inf
        self._record(f"lin.{status}", op, output=None if output is UNKNOWN else output)

    def ok(self, op: Operation, output: Any = None) -> None:
        """The operation completed and returned *output*."""
        self._complete(op, "ok", output)

    def fail(self, op: Operation) -> None:
        """The operation definitely did **not** take effect."""
        self._complete(op, "fail", UNKNOWN)

    def info(self, op: Operation) -> None:
        """The outcome is unknown: it may or may not have taken effect."""
        self._complete(op, "info", UNKNOWN)

    @contextlib.contextmanager
    def operation(
        self,
        client: Any,
        input: Any,
        *,
        fail_on: type[BaseException] | tuple[type[BaseException], ...] = (),
    ) -> Iterator[Operation]:
        """Record an operation around a block; set ``op.output`` inside it.

        Exceptions listed in *fail_on* mark the operation as definitely
        failed; any other exception marks it as unknown (``info``).  The
        exception is always re-raised.
        """
        op = self.invoke(client, input)
        try:
            yield op
        except BaseException as exc:
            if op.status == "pending":
                if fail_on and isinstance(exc, fail_on):
                    self.fail(op)
                else:
                    self.info(op)
            raise
        if op.status == "pending":
            self.ok(op, None if op.output is UNKNOWN else op.output)

    def operations(self) -> list[Operation]:
        """Operations to check: failed ones are dropped, pending ones are unknown."""
        return [op for op in self._ops if op.status != "fail"]

    @property
    def all_operations(self) -> list[Operation]:
        return list(self._ops)
