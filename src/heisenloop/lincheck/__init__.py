"""Linearizability checking for concurrent histories.

Record what your clients did with a :class:`History`, describe the object's
sequential behaviour with a :class:`Model`, and :func:`check` whether some
legal sequential order explains everything that was observed::

    from heisenloop.lincheck import History, KVModel, check

    history = History()
    ...  # clients record invoke/ok/fail/info around each call
    result = check(history, KVModel())
    assert result, result.explain()

Works on its own (any asyncio or threaded test can record a history) and is
integrated with :class:`heisenloop.Simulation` via ``sim.history``.
"""

from ._checker import CheckResult, LinearizabilityError, PartitionResult, check
from ._history import UNKNOWN, History, Operation, format_input
from ._models import KVModel, Model, QueueModel, RegisterModel

__all__ = [
    "UNKNOWN",
    "CheckResult",
    "History",
    "KVModel",
    "LinearizabilityError",
    "Model",
    "Operation",
    "PartitionResult",
    "QueueModel",
    "RegisterModel",
    "check",
    "format_input",
]
