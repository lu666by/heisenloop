"""heisenloop -- deterministic simulation testing for Python asyncio.

Run real asyncio code -- servers, clients, retries, timeouts -- inside a
seeded simulation with virtual time, a faulty network, crashing nodes and
lossy disks.  Every run is a pure function of its seed: a race that shows up
once in a million runs in production shows up on *the same seed* every time
here.  Turn Heisenbugs into Bohrbugs.

Quick start::

    import asyncio, heisenloop

    async def main():
        await asyncio.sleep(3600)          # instant: time is virtual
        return "done"

    heisenloop.run(main(), seed=1)

See https://github.com/lu666by/heisenloop for the full guide.
"""

from ._disk import SimDisk, SimFile
from ._errors import (
    Deadlock,
    HeisenloopError,
    NondeterminismError,
    NotSimulated,
    SimulationLimitExceeded,
    UnhandledError,
)
from ._explore import ExploreReport, SeedFailure, check_determinism, explore, simulate
from ._loop import SimLoop
from ._nemesis import Nemesis
from ._net import Network, SimDatagramTransport, SimServer, SimTransport
from ._node import Incarnation, Node
from ._sim import (
    Simulation,
    buggify,
    current,
    current_node,
    in_simulation,
    log,
    rng,
    run,
)
from ._trace import Event, Trace

__version__ = "0.2.0"

__all__ = [
    "Deadlock",
    "Event",
    "ExploreReport",
    "HeisenloopError",
    "Incarnation",
    "Nemesis",
    "Network",
    "Node",
    "NondeterminismError",
    "NotSimulated",
    "SeedFailure",
    "SimDatagramTransport",
    "SimDisk",
    "SimFile",
    "SimLoop",
    "SimServer",
    "SimTransport",
    "Simulation",
    "SimulationLimitExceeded",
    "Trace",
    "UnhandledError",
    "__version__",
    "buggify",
    "check_determinism",
    "current",
    "current_node",
    "explore",
    "in_simulation",
    "log",
    "rng",
    "run",
    "simulate",
]
