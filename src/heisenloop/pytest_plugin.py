"""pytest integration: ``--hl-seeds``, ``--hl-seed`` and ``--hl-report-dir``.

Installed automatically through the ``pytest11`` entry point.  The options
apply to every test decorated with :func:`heisenloop.simulate`::

    pytest --hl-seeds 2000            # soak: many more seeds than usual
    pytest --hl-seed 1337 -k failover # replay one failing seed
"""

from __future__ import annotations

from typing import Any

from . import __version__
from ._explore import _OVERRIDES


def pytest_addoption(parser: Any) -> None:
    group = parser.getgroup("heisenloop", "deterministic simulation testing")
    group.addoption(
        "--hl-seeds",
        type=int,
        default=None,
        metavar="N",
        help="run every @heisenloop.simulate test with N seeds (overrides the decorator)",
    )
    group.addoption(
        "--hl-seed",
        type=int,
        default=None,
        metavar="SEED",
        help="replay a single seed in every @heisenloop.simulate test",
    )
    group.addoption(
        "--hl-report-dir",
        default=None,
        metavar="DIR",
        help="directory for HTML reports of failing seeds ('off' to disable; default .heisenloop)",
    )


def pytest_configure(config: Any) -> None:
    _OVERRIDES.clear()
    for option, key in (
        ("hl_seeds", "seeds"),
        ("hl_seed", "seed"),
        ("hl_report_dir", "report_dir"),
    ):
        value = config.getoption(option, default=None)
        if value is not None:
            _OVERRIDES[key] = value


def pytest_unconfigure(config: Any) -> None:
    _OVERRIDES.clear()


def pytest_report_header(config: Any) -> str | None:
    bits = [f"heisenloop {__version__}"]
    if "seed" in _OVERRIDES:
        bits.append(f"replaying seed {_OVERRIDES['seed']}")
    elif "seeds" in _OVERRIDES:
        bits.append(f"{_OVERRIDES['seeds']} seeds per test")
    return ", ".join(bits)
