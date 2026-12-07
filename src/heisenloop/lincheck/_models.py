"""Sequential specifications ("models") for the linearizability checker."""

from __future__ import annotations

from collections.abc import Hashable
from typing import Any

from ._history import UNKNOWN, Operation, format_input

__all__ = ["KVModel", "Model", "QueueModel", "RegisterModel"]


class Model:
    """A sequential specification of the object under test.

    Subclasses implement :meth:`init` and :meth:`step`.  States must be
    hashable (use tuples / frozensets), because the checker memoizes
    ``(set of linearized operations, state)`` pairs -- that cache is what
    turns an exponential search into something that usually finishes in
    milliseconds.

    ``step`` receives ``output=UNKNOWN`` for operations whose outcome is
    unknown; it must then accept the operation and return the state the
    operation *would* produce.
    """

    def init(self) -> Hashable:
        raise NotImplementedError

    def step(self, state: Any, input: Any, output: Any) -> tuple[bool, Hashable]:
        raise NotImplementedError

    def partition(self, ops: list[Operation]) -> list[list[Operation]]:
        """Split the history into independently checkable parts (P-compositionality)."""
        return [ops]

    def partition_label(self, ops: list[Operation]) -> str:
        return ""

    def describe_operation(self, op: Operation) -> str:
        out = "?" if op.output is UNKNOWN else repr(op.output)
        return f"{format_input(op.input)} -> {out}"

    def describe_state(self, state: Any) -> str:
        return repr(state)


def _cas(state: Any, old: Any, new: Any, output: Any) -> tuple[bool, Any]:
    succeeds = state == old
    ok = output is UNKNOWN or bool(output) == succeeds
    return ok, (new if succeeds else state)


class RegisterModel(Model):
    """A single read/write register.

    Inputs: ``("read",)``, ``("write", v)``, ``("cas", old, new)`` (output:
    whether the swap happened).
    """

    def __init__(self, initial: Hashable = None) -> None:
        self.initial = initial

    def init(self) -> Hashable:
        return self.initial

    def step(self, state: Any, input: Any, output: Any) -> tuple[bool, Hashable]:
        kind = input[0]
        if kind == "read":
            return (output is UNKNOWN or output == state), state
        if kind == "write":
            return True, input[1]
        if kind == "cas":
            return _cas(state, input[1], input[2], output)
        raise ValueError(f"unknown register operation {kind!r}")


class KVModel(Model):
    """A key-value map, checked one key at a time.

    Inputs: ``("get", k)`` (output: value or ``None``), ``("put", k, v)``,
    ``("append", k, v)`` (strings concatenate, anything else builds a tuple),
    ``("delete", k)`` and ``("cas", k, old, new)``.

    Because keys are independent, the history is partitioned by key and each
    key is checked separately -- linearizability is *compositional*
    (Herlihy & Wing), so this is both sound and dramatically faster.
    """

    def init(self) -> Hashable:
        return None

    def step(self, state: Any, input: Any, output: Any) -> tuple[bool, Hashable]:
        kind = input[0]
        if kind == "get":
            return (output is UNKNOWN or output == state), state
        if kind == "put":
            return True, input[2]
        if kind == "append":
            value = input[2]
            if isinstance(value, str):
                return True, (state or "") + value
            return True, (state or ()) + (value,)
        if kind == "delete":
            return True, None
        if kind == "cas":
            return _cas(state, input[2], input[3], output)
        raise ValueError(f"unknown KV operation {kind!r}")

    def partition(self, ops: list[Operation]) -> list[list[Operation]]:
        by_key: dict[Any, list[Operation]] = {}
        for op in ops:
            by_key.setdefault(op.input[1], []).append(op)
        return list(by_key.values())

    def partition_label(self, ops: list[Operation]) -> str:
        return f"key {ops[0].input[1]!r}" if ops else ""


class QueueModel(Model):
    """A FIFO queue.  Inputs: ``("enqueue", v)`` and ``("dequeue",)``.

    ``dequeue`` returns the head of the queue, or ``None`` when it is empty.
    """

    def init(self) -> Hashable:
        return ()

    def step(self, state: Any, input: Any, output: Any) -> tuple[bool, Hashable]:
        kind = input[0]
        if kind == "enqueue":
            return True, (*state, input[1])
        if kind == "dequeue":
            head = state[0] if state else None
            ok = output is UNKNOWN or output == head
            return ok, (state[1:] if state else state)
        raise ValueError(f"unknown queue operation {kind!r}")
