"""How long does it take to catch each planted bug?  Prints a Markdown table.

python benchmarks/hunt.py
"""

from __future__ import annotations

import platform
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import heisenloop
from examples import http_payments, lease_lock, wal_kv

BUGS = [
    (wal_kv.buggy_ack, "acknowledges a write before fsync"),
    (wal_kv.buggy_dirty_reads, "serves a write before it is durable"),
    (wal_kv.buggy_no_truncate, "recovery keeps a torn record"),
    (wal_kv.buggy_unsynced_recovery, "recovery trusts the page cache"),
    (lease_lock.unsafe, "lock lease without fencing"),
    (lease_lock.check_clock, "re-checks the clock before writing"),
    (lease_lock.fenced_writes, "fencing tokens on writes only"),
    (http_payments.no_key, "retries a POST without an idempotency key"),
    (http_payments.check_then_act, "records the idempotency key after the work"),
]
FIXED = [wal_kv.correct, lease_lock.fenced, http_payments.reserved]


def main() -> None:
    print(f"Python {platform.python_version()} on {platform.system()} {platform.machine()}\n")
    print("| example | bug | first failing seed | wall time |")
    print("|---|---|---:|---:|")
    for target, bug in BUGS:
        started = time.perf_counter()
        report = heisenloop.explore(target, seeds=5000, check_determinism=False, report_dir="off")
        elapsed = time.perf_counter() - started
        seed = report.failures[0].seed if report.failures else "not found"
        name = f"`{target.__module__.split('.')[-1]}:{target.__name__}`"
        print(f"| {name} | {bug} | {seed} | {elapsed:.2f} s |")
    print()
    for target in FIXED:
        report = heisenloop.explore(target, seeds=2000, check_determinism=False, report_dir="off")
        rate = len(report.seeds) / report.wall_time
        print(
            f"`{target.__module__.split('.')[-1]}:{target.__name__}`: "
            f"{'all passed' if report.ok else 'FAILED'} over {len(report.seeds)} seeds "
            f"({rate:.0f} seeds/s, {report.virtual_time / report.wall_time:.0f}x real time)"
        )


if __name__ == "__main__":
    main()
