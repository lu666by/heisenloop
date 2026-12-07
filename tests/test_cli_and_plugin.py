"""The command line and the pytest plugin."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent


def cli(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "heisenloop", *args],
        capture_output=True,
        text=True,
        cwd=ROOT,
        timeout=600,
    )


def test_cli_explore_reports_the_failing_seed(tmp_path: Path) -> None:
    result = cli(
        "explore", "examples.wal_kv:buggy_ack", "--seeds", "5", "--report-dir", str(tmp_path)
    )
    assert result.returncode == 1, result.stdout + result.stderr
    assert "seed 0: FAILED" in result.stdout
    assert list(tmp_path.glob("*.html"))


def test_cli_replay_and_determinism(tmp_path: Path) -> None:
    report = tmp_path / "replay.html"
    result = cli("replay", "examples.wal_kv:correct", "--seed", "3", "--report", str(report))
    assert result.returncode == 0, result.stdout + result.stderr
    assert "passed" in result.stdout and report.exists()
    result = cli("determinism", "examples.wal_kv:correct", "--seed", "3", "--runs", "2")
    assert result.returncode == 0, result.stdout + result.stderr
    assert "identical traces" in result.stdout


def test_cli_rejects_a_bad_target() -> None:
    result = cli("explore", "no_colon_here")
    assert result.returncode != 0


PLUGIN_TEST = """
import heisenloop

@heisenloop.simulate(seeds=10)
async def test_scenario(sim):
    assert sim.seed != 7, "boom"
"""


def test_pytest_plugin_options(pytester: pytest.Pytester) -> None:
    pytester.makepyfile(PLUGIN_TEST)
    failing = pytester.runpytest("-p", "no:cacheprovider", "--hl-report-dir", "off")
    failing.assert_outcomes(failed=1)
    failing.stdout.fnmatch_lines(["*heisenloop*", "*failed on seed 7*", "*--hl-seed 7*"])

    pytester.runpytest("--hl-seeds", "5", "--hl-report-dir", "off").assert_outcomes(passed=1)
    pytester.runpytest("--hl-seed", "3").assert_outcomes(passed=1)
    pytester.runpytest("--hl-seed", "7", "--hl-report-dir", "off").assert_outcomes(failed=1)
