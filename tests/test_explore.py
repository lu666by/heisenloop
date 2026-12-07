"""Seed exploration, replay, determinism checks and the @simulate decorator."""

from __future__ import annotations

import asyncio
import contextlib
import itertools
from pathlib import Path

import pytest

import heisenloop
from heisenloop import NondeterminismError


async def racy(sim: heisenloop.Simulation) -> None:
    """Two read-modify-writes with an await in between: sometimes a lost update."""
    counter = 0

    async def increment() -> None:
        nonlocal counter
        await asyncio.sleep(sim.random.uniform(0, 0.01))
        seen = counter
        await asyncio.sleep(sim.random.uniform(0, 0.01))
        counter = seen + 1

    await asyncio.gather(increment(), increment())
    assert counter == 2, f"lost update: counter is {counter}"


def test_explore_finds_failing_seeds_and_replays_them(tmp_path: Path) -> None:
    report = heisenloop.explore(racy, seeds=40, stop_on_failure=False, report_dir=tmp_path)
    assert 0 < len(report.failures) < 40
    failure = report.failures[0]
    assert failure.reproducible is True
    assert "lost update" in str(failure.exception)
    assert failure.report_path and "<svg" in Path(failure.report_path).read_text("utf-8")
    with pytest.raises(AssertionError, match="lost update"):
        heisenloop.run(racy, seed=failure.seed)
    assert "failing seed" in report.summary()


def test_explore_stops_at_the_first_failure_by_default() -> None:
    report = heisenloop.explore(racy, seeds=40, report_dir="off")
    assert len(report.failures) == 1
    assert report.seeds[-1] == report.failures[0].seed


def test_explore_needs_a_fresh_coroutine_per_seed() -> None:
    coro = racy(heisenloop.Simulation(seed=0))
    with pytest.raises(TypeError):
        heisenloop.explore(coro, seeds=2)
    coro.close()


def test_check_determinism_passes_for_a_pure_scenario() -> None:
    digest = heisenloop.check_determinism(racy, seed=3, runs=3)
    assert isinstance(digest, str) and len(digest) == 32


_leak = itertools.count()


async def leaky() -> None:
    await asyncio.sleep(1 + next(_leak) % 2)  # state shared between runs


def test_check_determinism_pinpoints_divergence() -> None:
    with pytest.raises(NondeterminismError, match="diverged"):
        heisenloop.check_determinism(leaky, seed=0)


def test_simulate_runs_many_seeds() -> None:
    seen: list[int] = []

    @heisenloop.simulate(seeds=25)
    async def scenario(sim: heisenloop.Simulation) -> None:
        seen.append(sim.seed)
        await asyncio.sleep(1)

    scenario()
    assert seen == list(range(25))


def test_simulate_annotates_failures(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("HEISENLOOP_REPORT_DIR", str(tmp_path))

    @heisenloop.simulate(seeds=50)
    async def scenario(sim: heisenloop.Simulation) -> None:
        await racy(sim)

    with pytest.raises(AssertionError) as info:
        scenario()
    notes = "\n".join(info.value.__notes__)
    assert "failed on seed" in notes
    assert "--hl-seed" in notes
    assert "replay reproduced the failure exactly" in notes
    assert list(tmp_path.glob("*.html"))


def test_environment_overrides_select_seeds(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[int] = []

    @heisenloop.simulate(seeds=100)
    async def scenario(sim: heisenloop.Simulation) -> None:
        seen.append(sim.seed)

    monkeypatch.setenv("HEISENLOOP_SEED", "1234")
    scenario()
    assert seen == [1234]
    monkeypatch.delenv("HEISENLOOP_SEED")
    monkeypatch.setenv("HEISENLOOP_SEEDS", "3")
    seen.clear()
    scenario()
    assert seen == [0, 1, 2]


def test_simulate_rejects_sync_functions() -> None:
    with pytest.raises(TypeError):
        heisenloop.simulate(lambda: None)


def test_html_report_is_self_contained(tmp_path: Path) -> None:
    sim = heisenloop.Simulation(seed=0)
    with contextlib.suppress(AssertionError):
        sim.run(racy)
    html = Path(sim.save_report(tmp_path / "report.html")).read_text("utf-8")
    assert html.lower().startswith("<!doctype html>")
    assert "<svg" in html
    assert "<script src" not in html and "<link" not in html
