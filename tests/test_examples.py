"""The bundled examples: every planted bug is found, the fixes hold."""

from __future__ import annotations

from typing import Any

import pytest

import heisenloop
from examples import lease_lock, wal_kv

BUGGY = [
    wal_kv.buggy_ack,
    wal_kv.buggy_dirty_reads,
    wal_kv.buggy_no_truncate,
    wal_kv.buggy_unsynced_recovery,
    lease_lock.unsafe,
    lease_lock.check_clock,
    lease_lock.fenced_writes,
]


@pytest.mark.parametrize("target", BUGGY, ids=lambda t: f"{t.__module__}.{t.__name__}")
def test_planted_bug_is_found_and_reproducible(target: Any) -> None:
    report = heisenloop.explore(target, seeds=1500, report_dir="off")
    assert not report.ok, f"no failing seed for {target.__name__}"
    failure = report.failures[0]
    assert failure.reproducible is True
    assert isinstance(failure.exception, AssertionError)


@pytest.mark.parametrize(
    "target", [wal_kv.correct, lease_lock.fenced], ids=lambda t: f"{t.__module__}.{t.__name__}"
)
def test_correct_versions_pass(target: Any) -> None:
    report = heisenloop.explore(target, seeds=150, report_dir="off")
    assert report.ok, report.summary()


def test_the_failure_explains_itself() -> None:
    report = heisenloop.explore(wal_kv.buggy_ack, seeds=100, report_dir="off")
    message = str(report.failures[0].exception)
    assert "NOT linearizable" in message
    assert "impossible" in message
