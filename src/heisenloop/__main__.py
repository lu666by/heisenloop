"""Command line: explore seeds, replay one, or check determinism.

heisenloop explore  examples.wal_kv:buggy_scenario --seeds 500
heisenloop replay   examples.wal_kv:buggy_scenario --seed 17 --report out.html
heisenloop determinism examples.wal_kv:buggy_scenario --seed 17 --runs 3
"""

from __future__ import annotations

import argparse
import importlib
import os
import subprocess
import sys
import traceback
from typing import Any

from . import __version__
from ._errors import NondeterminismError
from ._explore import check_determinism, explore
from ._sim import Simulation


def _load(spec: str) -> Any:
    if ":" not in spec:
        raise SystemExit(f"target must look like 'package.module:function', got {spec!r}")
    module_name, _, attr = spec.partition(":")
    if os.getcwd() not in sys.path:
        sys.path.insert(0, os.getcwd())
    module = importlib.import_module(module_name)
    target = module
    for part in attr.split("."):
        target = getattr(target, part)
    return target


def _cmd_explore(args: argparse.Namespace) -> int:
    target = _load(args.target)
    total = args.seeds

    def progress(i: int, n: int, sim: Simulation, exc: BaseException | None) -> None:
        if exc is not None:
            print(f"  seed {sim.seed}: FAILED ({type(exc).__name__}: {exc})".splitlines()[0])
        elif not args.quiet and (i + 1) % max(1, n // 20) == 0:
            print(f"  {i + 1}/{n} seeds ok", flush=True)

    print(f"heisenloop {__version__}: exploring {total} seed(s) of {args.target} from {args.start}")
    report = explore(
        target,
        total,
        start=args.start,
        stop_on_failure=not args.keep_going,
        check_determinism=not args.no_verify,
        report_dir=args.report_dir,
        progress=progress,
    )
    print(report.summary())
    if report.failures and args.show_traceback:
        print(report.failures[0].traceback)
    return 1 if report.failures else 0


def _cmd_replay(args: argparse.Namespace) -> int:
    target = _load(args.target)
    sim = Simulation(args.seed)
    code = 0
    try:
        result = sim.run(target)
        print(f"seed {args.seed}: passed, result={result!r}")
    except BaseException as exc:
        if isinstance(exc, KeyboardInterrupt):
            raise
        code = 1
        print(f"seed {args.seed}: FAILED")
        traceback.print_exception(exc)
    if args.trace:
        print(sim.trace.format(last=args.trace))
    if args.report:
        print(f"report written to {os.path.abspath(sim.save_report(args.report))}")
    st = sim.stats()
    print(
        f"virtual time {st['virtual_time']:.6f}s, wall time {st['wall_time']:.3f}s, "
        f"{st['steps']:,} steps, digest {st['digest']}"
    )
    return code


def _cmd_determinism(args: argparse.Namespace) -> int:
    target = _load(args.target)
    try:
        digest = check_determinism(target, seed=args.seed, runs=args.runs)
    except NondeterminismError as exc:
        print(exc)
        return 1
    print(f"seed {args.seed}: {args.runs} runs produced identical traces (digest {digest})")
    return 0


def _pin_hash_seed(argv: list[str] | None) -> int | None:
    """Re-run under ``PYTHONHASHSEED=0`` unless the hash seed is already fixed.

    ``str``/``bytes`` hashes are salted per process, so iterating over a set
    of strings visits them in a different order in every process.  Inside
    one ``explore`` that is harmless, but a ``replay`` in a fresh process
    could take a different path.  Pinning the salt makes seeds portable.
    """
    if os.environ.get("PYTHONHASHSEED") or os.environ.get("HEISENLOOP_NO_REEXEC"):
        return None
    env = {**os.environ, "PYTHONHASHSEED": "0", "HEISENLOOP_NO_REEXEC": "1"}
    args = sys.argv[1:] if argv is None else argv
    return subprocess.call([sys.executable, "-m", "heisenloop", *args], env=env)


def main(argv: list[str] | None = None) -> int:
    code = _pin_hash_seed(argv)
    if code is not None:
        return code
    parser = argparse.ArgumentParser(
        prog="heisenloop", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--version", action="version", version=f"heisenloop {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("explore", help="run a scenario under many seeds")
    p.add_argument("target", help="package.module:async_function")
    p.add_argument("--seeds", type=int, default=100)
    p.add_argument("--start", type=int, default=0)
    p.add_argument("--keep-going", action="store_true", help="do not stop at the first failure")
    p.add_argument("--no-verify", action="store_true", help="skip replaying failing seeds")
    p.add_argument("--report-dir", default=None, help="write an HTML report per failing seed")
    p.add_argument("--show-traceback", action="store_true")
    p.add_argument("--quiet", action="store_true")
    p.set_defaults(func=_cmd_explore)

    p = sub.add_parser("replay", help="run one seed and show what happened")
    p.add_argument("target")
    p.add_argument("--seed", type=int, required=True)
    p.add_argument("--report", default=None, help="write an HTML report to this path")
    p.add_argument("--trace", type=int, default=0, metavar="N", help="print the last N events")
    p.set_defaults(func=_cmd_replay)

    p = sub.add_parser("determinism", help="check that a seed always produces the same run")
    p.add_argument("target")
    p.add_argument("--seed", type=int, default=0)
    p.add_argument("--runs", type=int, default=3)
    p.set_defaults(func=_cmd_determinism)

    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    sys.exit(main())
