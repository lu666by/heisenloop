"""Linearizability checking.

The algorithm is Wing & Gong's backtracking search with Lowe's
improvements, in the "just-in-time linearization" formulation popularized
by Porcupine (Anish Athalye):

1. Turn the history into a doubly linked list of call/return events
   sorted by time.
2. Walk the list.  At a *call* event, try to linearize that operation now:
   if the sequential model accepts it, remove ("lift") its call and return
   events from the list and restart from the head.
3. At a *return* event the operation it belongs to has not been linearized
   yet, but it already returned -- so some earlier choice was wrong:
   backtrack by popping the last linearized operation and trying the next
   candidate after it.
4. Memoize ``(set of linearized operations, model state)``.  Two different
   orders that reach the same state with the same operations done are
   interchangeable, which prunes the factorial search space dramatically.

The history is first split with the model's ``partition`` (e.g. per key):
linearizability is compositional, so each part can be checked alone.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from time import perf_counter as _perf_counter
from typing import Any

from ._history import UNKNOWN, History, Operation
from ._models import Model

__all__ = ["CheckResult", "LinearizabilityError", "PartitionResult", "check"]


class LinearizabilityError(AssertionError):
    """Raised by :meth:`CheckResult.raise_if_failed` for an illegal history."""

    def __init__(self, message: str, result: CheckResult | None = None) -> None:
        super().__init__(message)
        self.result = result


class _Entry:
    __slots__ = ("is_call", "match", "next", "op", "prev")

    def __init__(self, op: int, is_call: bool) -> None:
        self.op = op
        self.is_call = is_call
        self.match: _Entry | None = None
        self.prev: _Entry | None = None
        self.next: _Entry | None = None


def _lift(call: _Entry) -> None:
    assert call.prev is not None and call.next is not None and call.match is not None
    call.prev.next = call.next
    call.next.prev = call.prev
    ret = call.match
    assert ret.prev is not None
    ret.prev.next = ret.next
    if ret.next is not None:
        ret.next.prev = ret.prev


def _unlift(call: _Entry) -> None:
    ret = call.match
    assert ret is not None and ret.prev is not None
    ret.prev.next = ret
    if ret.next is not None:
        ret.next.prev = ret
    assert call.prev is not None and call.next is not None
    call.prev.next = call
    call.next.prev = call


def _output_of(op: Operation) -> Any:
    return op.output if op.status == "ok" else UNKNOWN


@dataclass
class PartitionResult:
    """Result for one independently checked part of the history."""

    ok: bool | None
    ops: list[Operation]
    label: str = ""
    #: A full linearization if ``ok``; otherwise the longest legal prefix found.
    order: list[int] = field(default_factory=list)
    #: Model state after ``order``.
    state: Any = None
    #: Operations that could have been linearized next, but none of which works.
    candidates: list[int] = field(default_factory=list)
    explored: int = 0


@dataclass
class CheckResult:
    """The verdict of :func:`check`.  Truthy only if the history is linearizable."""

    ok: bool | None
    model: Model
    partitions: list[PartitionResult]
    elapsed: float

    def __bool__(self) -> bool:
        return self.ok is True

    @property
    def failure(self) -> PartitionResult | None:
        for part in self.partitions:
            if part.ok is False:
                return part
        return None

    @property
    def culprits(self) -> list[Operation]:
        """Operations involved in the violation (the stuck candidates)."""
        part = self.failure
        return [part.ops[i] for i in part.candidates] if part else []

    def _fmt(self, op: Operation) -> str:
        end = "    ?   " if op.ret_time is None or op.status != "ok" else f"{op.ret_time:8.4f}"
        return (
            f"[{op.call_time:8.4f}s .. {end}s] {op.client:<10} {self.model.describe_operation(op)}"
        )

    def explain(self, max_prefix: int = 30) -> str:
        total = sum(len(p.ops) for p in self.partitions)
        if self.ok is True:
            return (
                f"linearizable: {total} operation(s) in {len(self.partitions)} partition(s), "
                f"checked in {self.elapsed * 1000:.1f} ms"
            )
        if self.ok is None:
            return (
                f"linearizability check timed out after {self.elapsed:.2f}s "
                f"({total} operations); try a shorter history or a larger timeout"
            )
        part = self.failure
        assert part is not None
        ops = part.ops
        where = f" ({part.label})" if part.label else ""
        lines = [f"history is NOT linearizable{where}: no legal sequential order exists."]
        lines.append(
            f"Longest linearizable prefix: {len(part.order)} of {len(ops)} operation(s) "
            f"in this partition"
        )
        shown = part.order[-max_prefix:]
        if len(part.order) > len(shown):
            lines.append(f"   ... {len(part.order) - len(shown)} earlier operation(s) omitted")
        start = len(part.order) - len(shown)
        for k, idx in enumerate(shown, start=start + 1):
            lines.append(f"  {k:>3}. {self._fmt(ops[idx])}")
        lines.append(f"Model state after that prefix: {self.model.describe_state(part.state)}")
        lines.append("None of the operations that could come next can take effect:")
        for idx in part.candidates:
            op = ops[idx]
            legal, _ = self.model.step(part.state, op.input, _output_of(op))
            why = (
                "legal here, but every order that follows is illegal"
                if legal
                else "impossible in this state"
            )
            lines.append(f"    x {self._fmt(op)}   <- {why}")
        return "\n".join(lines)

    def raise_if_failed(self) -> None:
        if self.ok is False:
            raise LinearizabilityError(self.explain(), result=self)

    def __str__(self) -> str:
        return self.explain()


def check(
    history: History | list[Operation], model: Model, *, timeout: float | None = None
) -> CheckResult:
    """Decide whether *history* is linearizable with respect to *model*.

    Returns a :class:`CheckResult`; ``result.ok`` is ``True``, ``False`` or
    ``None`` (timed out).  Operations recorded as ``fail`` are ignored;
    ``info`` and still-pending operations may or may not have taken effect.
    """
    if isinstance(history, History):
        ops = history.operations()
    else:
        ops = [op for op in history if op.status != "fail"]
    started = _perf_counter()
    deadline = None if timeout is None else started + timeout
    results: list[PartitionResult] = []
    verdict: bool | None = True
    for part in model.partition(ops):
        result = _check_partition(part, model, deadline)
        result.label = model.partition_label(part)
        results.append(result)
        if result.ok is False:
            verdict = False
            break
        if result.ok is None:
            verdict = None
    return CheckResult(verdict, model, results, _perf_counter() - started)


def _check_partition(ops: list[Operation], model: Model, deadline: float | None) -> PartitionResult:
    n = len(ops)
    init = model.init()
    if n == 0:
        return PartitionResult(True, ops, order=[], state=init)

    events: list[tuple[float, int, int]] = []
    for i, op in enumerate(ops):
        events.append((op.call, 0, i))
        events.append((op.ret, 1, i))
    events.sort()

    head = _Entry(-1, False)
    calls: list[_Entry | None] = [None] * n
    prev = head
    for _, kind, i in events:
        entry = _Entry(i, kind == 0)
        prev.next = entry
        entry.prev = prev
        prev = entry
        if kind == 0:
            calls[i] = entry
        else:
            call = calls[i]
            assert call is not None, "operation returned before it was invoked"
            call.match = entry

    step = model.step
    state: Any = init
    linearized = 0
    cache: set[tuple[int, Any]] = set()
    stack: list[tuple[_Entry, Any]] = []
    best_order: list[int] = []
    best_state: Any = init
    explored = 0
    cursor = head.next

    while head.next is not None:
        explored += 1
        if deadline is not None and not explored & 0x3FF and _perf_counter() > deadline:
            return PartitionResult(None, ops, order=best_order, state=best_state, explored=explored)
        assert cursor is not None
        if cursor.is_call:
            op = ops[cursor.op]
            legal, new_state = step(state, op.input, _output_of(op))
            if legal:
                new_linearized = linearized | (1 << cursor.op)
                key = (new_linearized, new_state)
                if key not in cache:
                    cache.add(key)
                    stack.append((cursor, state))
                    state = new_state
                    linearized = new_linearized
                    _lift(cursor)
                    cursor = head.next
                    continue
            cursor = cursor.next
        else:
            if len(stack) > len(best_order):
                best_order = [e.op for e, _ in stack]
                best_state = state
            if not stack:
                return PartitionResult(
                    False,
                    ops,
                    order=best_order,
                    state=best_state,
                    candidates=_candidates(ops, best_order),
                    explored=explored,
                )
            top, state = stack.pop()
            linearized &= ~(1 << top.op)
            _unlift(top)
            cursor = top.next

    return PartitionResult(
        True, ops, order=[e.op for e, _ in stack], state=state, explored=explored
    )


def _candidates(ops: list[Operation], order: list[int]) -> list[int]:
    done = set(order)
    remaining = [i for i in range(len(ops)) if i not in done]
    if not remaining:
        return []
    earliest_return = min(ops[i].ret for i in remaining)
    picks = [i for i in remaining if ops[i].call < earliest_return]
    return sorted(picks, key=lambda i: ops[i].call)
