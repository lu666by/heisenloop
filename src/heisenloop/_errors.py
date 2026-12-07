"""Exceptions raised by heisenloop."""

from __future__ import annotations


class HeisenloopError(Exception):
    """Base class for all heisenloop errors."""


class Deadlock(HeisenloopError):
    """Every task is blocked and nothing is scheduled: the run can never finish.

    In a real deployment this is a hang.  In the simulation we can prove it,
    because virtual time cannot advance without a timer.
    """


class SimulationLimitExceeded(HeisenloopError):
    """The run exceeded ``max_time`` (virtual seconds) or ``max_steps``."""


class UnhandledError(HeisenloopError):
    """A callback or background task failed and nobody handled the exception."""


class NondeterminismError(HeisenloopError):
    """Two runs with the same seed diverged.

    Something outside the simulation leaked into the run: real threads,
    wall-clock time captured before patching, iteration over sets of objects
    ordered by memory address, and so on.
    """


class NotSimulated(HeisenloopError, NotImplementedError):
    """The requested operation has no simulated counterpart.

    Subclasses :class:`NotImplementedError` so that frameworks which already
    tolerate missing features (for example ``add_signal_handler`` on Windows)
    keep working inside the simulation.
    """
