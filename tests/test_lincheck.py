"""The linearizability checker, including a brute-force cross-check."""

from __future__ import annotations

import itertools
import math
import random
from typing import Any

import pytest

from heisenloop.lincheck import (
    UNKNOWN,
    History,
    KVModel,
    LinearizabilityError,
    Model,
    Operation,
    QueueModel,
    RegisterModel,
    check,
)


def op(
    id: int,
    input: Any,
    call: int,
    ret: int | None = None,
    output: Any = None,
    status: str = "ok",
    client: str | None = None,
) -> Operation:
    """An operation with explicit logical timestamps; ``ret=None`` = never returned."""
    done = status == "ok"
    return Operation(
        id=id,
        client=client or f"c{id}",
        input=input,
        call=call,
        call_time=float(call),
        output=output if done else UNKNOWN,
        ret=ret if done and ret is not None else math.inf,
        ret_time=float(ret) if ret is not None else None,
        status=status,
    )


W = lambda v: ("write", v)  # noqa: E731
R = ("read",)


def test_sequential_history_is_linearizable() -> None:
    history = [op(0, W(1), 1, 2), op(1, R, 3, 4, output=1)]
    assert check(history, RegisterModel()).ok is True


def test_concurrent_read_may_see_old_or_new_value() -> None:
    for seen in (None, 1):
        history = [op(0, W(1), 1, 4), op(1, R, 2, 3, output=seen)]
        assert check(history, RegisterModel()).ok is True


def test_stale_read_is_caught_and_explained() -> None:
    history = [op(0, W(1), 1, 2), op(1, R, 3, 4, output=None)]
    result = check(history, RegisterModel())
    assert result.ok is False
    assert [o.id for o in result.culprits] == [1]
    assert "impossible" in result.explain()
    with pytest.raises(LinearizabilityError):
        result.raise_if_failed()


def test_info_operations_may_or_may_not_take_effect() -> None:
    maybe = op(0, W(1), 1, status="info")
    assert check([maybe, op(1, R, 2, 3, output=1)], RegisterModel()).ok is True
    assert check([maybe, op(1, R, 2, 3, output=None)], RegisterModel()).ok is True
    # ...but it cannot take effect and then un-happen:
    flicker = [maybe, op(1, R, 2, 3, output=1), op(2, R, 4, 5, output=None)]
    assert check(flicker, RegisterModel()).ok is False


def test_failed_operations_never_happened() -> None:
    failed = op(0, W(1), 1, status="fail")
    assert check([failed, op(1, R, 2, 3, output=1)], RegisterModel()).ok is False
    assert check([failed, op(1, R, 2, 3, output=None)], RegisterModel()).ok is True


def test_compare_and_set() -> None:
    history = [
        op(0, W(1), 1, 2),
        op(1, ("cas", 1, 2), 3, 4, output=True),
        op(2, ("cas", 1, 3), 5, 6, output=True),  # impossible: the value is 2 by now
    ]
    assert check(history, RegisterModel()).ok is False


def test_kv_model_checks_keys_independently() -> None:
    history = [
        op(0, ("put", "x", 1), 1, 2),
        op(1, ("put", "y", 1), 3, 4),
        op(2, ("get", "x"), 5, 6, output=1),
        op(3, ("get", "y"), 7, 8, output=None),  # stale
    ]
    result = check(history, KVModel())
    assert result.ok is False
    assert "key 'y'" in result.explain()


def test_queue_model() -> None:
    enq = [op(0, ("enqueue", "a"), 1, 2), op(1, ("enqueue", "b"), 3, 4)]
    assert check([*enq, op(2, ("dequeue",), 5, 6, output="a")], QueueModel()).ok is True
    assert check([*enq, op(2, ("dequeue",), 5, 6, output="b")], QueueModel()).ok is False


def test_history_recording_api() -> None:
    clock = iter(range(100))
    history = History(clock=lambda: float(next(clock)))
    with history.operation("c1", W(1)):
        pass
    with history.operation("c1", R) as read:
        read.output = 1
    with pytest.raises(ConnectionError), history.operation("c2", W(2)):
        raise ConnectionError("timeout")  # unknown outcome -> info
    with pytest.raises(KeyError), history.operation("c2", W(3), fail_on=KeyError):
        raise KeyError("rejected")  # definite failure -> dropped
    statuses = [o.status for o in history.all_operations]
    assert statuses == ["ok", "ok", "info", "fail"]
    assert len(history.operations()) == 3
    assert check(history, RegisterModel()).ok is True


# ---------------------------------------------------------------- oracle
def brute_force(ops: list[Operation], model: Model) -> bool:
    """Try every subset of uncertain ops and every real-time-respecting order."""
    ops = [o for o in ops if o.status != "fail"]
    sure = [o for o in ops if o.status == "ok"]
    unsure = [o for o in ops if o.status != "ok"]
    for k in range(len(unsure) + 1):
        for extra in itertools.combinations(unsure, k):
            chosen = sure + list(extra)
            for order in itertools.permutations(chosen):
                pos = {o.id: i for i, o in enumerate(order)}
                if any(a.ret < b.call and pos[a.id] > pos[b.id] for a in chosen for b in chosen):
                    continue
                state, legal = model.init(), True
                for o in order:
                    legal, state = model.step(state, o.input, o.output)
                    if not legal:
                        break
                if legal:
                    return True
    return False


def random_history(rng: random.Random) -> list[Operation]:
    """Up to 6 register ops from 3 clients with random overlaps and outcomes."""
    plans = {c: rng.randint(1, 2) for c in ("a", "b", "c")}
    pending: dict[str, Operation] = {}
    ops: list[Operation] = []
    written = [None]
    tick = 0
    while plans or pending:
        tick += 1
        idle = [c for c in plans if c not in pending]
        if pending and (not idle or rng.random() < 0.5):
            client = rng.choice(sorted(pending))
            o = pending.pop(client)
            o.status = rng.choices(["ok", "info", "fail"], [8, 1, 1])[0]
            if o.status == "ok":
                o.ret, o.ret_time = tick, float(tick)
                o.output = rng.choice(written) if o.input == R else None
        else:
            client = rng.choice(idle)
            plans[client] -= 1
            if not plans[client]:
                del plans[client]
            value = len(ops) + 1
            if rng.random() < 0.5:
                written.append(value)
            o = Operation(
                id=len(ops),
                client=client,
                input=W(value) if rng.random() < 0.5 else R,
                call=tick,
                call_time=float(tick),
            )
            ops.append(o)
            pending[client] = o
    return ops


def test_checker_agrees_with_brute_force_on_random_histories() -> None:
    rng = random.Random(2026)
    verdicts = []
    for _ in range(400):
        history = random_history(rng)
        expected = brute_force(history, RegisterModel())
        assert check(history, RegisterModel()).ok is expected, history
        verdicts.append(expected)
    assert 0.2 < sum(verdicts) / len(verdicts) < 0.9  # both outcomes are well covered
