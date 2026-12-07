"""Named, independent random streams derived from a single seed.

Every source of randomness in a simulation (network latency, fault
injection, timer tie-breaking, user code, ...) draws from its *own* stream.
That keeps runs stable under small changes: sending one extra network
message does not shift the fault schedule, so a failing seed tends to keep
failing while you add logging to investigate it.
"""

from __future__ import annotations

import hashlib
import random

__all__ = ["RngStreams", "derive_seed"]


def derive_seed(seed: int, *names: str) -> int:
    """Derive a 64-bit seed from *seed* and a path of stream names.

    Uses BLAKE2b instead of :func:`hash`, because ``hash(str)`` is salted per
    process (``PYTHONHASHSEED``) and would make replays non-portable.
    """
    h = hashlib.blake2b(digest_size=8)
    h.update(str(int(seed)).encode())
    for name in names:
        h.update(b"\x00")
        h.update(name.encode())
    return int.from_bytes(h.digest(), "big")


class RngStreams:
    """A lazily populated family of :class:`random.Random` streams."""

    __slots__ = ("_streams", "seed")

    def __init__(self, seed: int) -> None:
        self.seed = int(seed)
        self._streams: dict[str, random.Random] = {}

    def stream(self, name: str) -> random.Random:
        rng = self._streams.get(name)
        if rng is None:
            rng = self._streams[name] = random.Random(derive_seed(self.seed, name))
        return rng

    __getitem__ = stream
