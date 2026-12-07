"""Context variables shared by the loop, nodes and the simulated network."""

from __future__ import annotations

import contextvars
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ._node import Incarnation

#: The node incarnation that owns the currently running code, or ``None`` for
#: the test driver.  Every callback scheduled on the simulated loop remembers
#: the incarnation that was current when it was scheduled.  When a node
#: crashes, its incarnation dies and all of its pending callbacks are
#: discarded -- the coroutines are frozen exactly where they were, just like
#: a process that received SIGKILL.
CURRENT_INCARNATION: contextvars.ContextVar[Incarnation | None] = contextvars.ContextVar(
    "heisenloop_incarnation", default=None
)


def incarnation_of(context: contextvars.Context | None) -> Incarnation | None:
    """Return the incarnation recorded in *context* (or the current one)."""
    if context is None:
        return CURRENT_INCARNATION.get()
    return context.get(CURRENT_INCARNATION)
