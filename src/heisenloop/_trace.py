"""The event trace of a simulation run, and its determinism digest."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterator
from typing import TYPE_CHECKING, Any, NamedTuple

if TYPE_CHECKING:
    from ._sim import Simulation

__all__ = ["Event", "Trace"]


class Event(NamedTuple):
    seq: int
    time: float
    step: int
    kind: str
    node: str | None
    data: dict[str, Any]

    def format(self) -> str:
        fields = " ".join(f"{k}={_short(v)}" for k, v in self.data.items())
        where = self.node or "-"
        return f"[t={self.time:12.6f} step={self.step:>8}] {where:<10} {self.kind:<16} {fields}"


def _short(value: Any, limit: int = 60) -> str:
    text = value if isinstance(value, str) else repr(value)
    return text if len(text) <= limit else text[: limit - 3] + "..."


def _stable(value: Any) -> str:
    """A representation that is identical across runs (no memory addresses)."""
    if value is None or isinstance(value, (bool, int, str)):
        return repr(value)
    if isinstance(value, float):
        return format(value, ".9g")
    if isinstance(value, (bytes, bytearray)):
        return f"<{len(value)}B:{hashlib.blake2b(bytes(value), digest_size=6).hexdigest()}>"
    if isinstance(value, (list, tuple)):
        return "(" + ",".join(_stable(v) for v in value) + ")"
    if isinstance(value, dict):
        return "{" + ",".join(f"{_stable(k)}:{_stable(v)}" for k, v in value.items()) + "}"
    return f"<{type(value).__name__}>"


class Trace:
    """Every interesting thing that happened during a run, in order.

    Besides the event list (capped at ``limit`` entries to bound memory) the
    trace maintains a running BLAKE2b digest of *all* events.  Two runs of
    the same seed must produce the same digest; if they do not, something
    nondeterministic leaked into the simulation.
    """

    def __init__(self, sim: Simulation, *, limit: int = 200_000, enabled: bool = True) -> None:
        self._sim = sim
        self.limit = limit
        self.enabled = enabled
        self.events: list[Event] = []
        self.count = 0
        self.truncated = False
        self._hash = hashlib.blake2b(digest_size=16)

    def record(self, kind: str, node: str | None = None, /, **data: Any) -> None:
        if not self.enabled:
            return
        loop = self._sim.loop
        t = loop._time
        step = loop._steps
        index = self.count
        self.count += 1
        self._hash.update(f"{kind}|{node}|{format(t, '.9g')}|{step}|{_stable(data)}\n".encode())
        if len(self.events) < self.limit:
            self.events.append(Event(index, t, step, kind, node, data))
        else:
            self.truncated = True

    @property
    def digest(self) -> str:
        """Hex digest of every event recorded so far."""
        return self._hash.copy().hexdigest()

    def __len__(self) -> int:
        return len(self.events)

    def __iter__(self) -> Iterator[Event]:
        return iter(self.events)

    def filter(self, kind: str | None = None, node: str | None = None) -> list[Event]:
        """Events whose kind starts with *kind* and (optionally) on *node*."""
        return [
            e
            for e in self.events
            if (kind is None or e.kind.startswith(kind)) and (node is None or e.node == node)
        ]

    def tail(self, n: int = 25) -> list[str]:
        return [e.format() for e in self.events[-n:]]

    def format(self, last: int | None = None) -> str:
        events = self.events if last is None else self.events[-last:]
        return "\n".join(e.format() for e in events)

    def to_json(self) -> str:
        return json.dumps(
            [
                {
                    "i": e.seq,
                    "t": e.time,
                    "step": e.step,
                    "kind": e.kind,
                    "node": e.node,
                    "data": {k: _jsonable(v) for k, v in e.data.items()},
                }
                for e in self.events
            ]
        )


def _jsonable(value: Any) -> Any:
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, (list, tuple)):
        return [_jsonable(v) for v in value]
    if isinstance(value, dict):
        return {str(k): _jsonable(v) for k, v in value.items()}
    return _stable(value)
