"""The simulated disk: page cache, fsync, directory entries, torn writes."""

from __future__ import annotations

import errno
from typing import Any

import pytest

import heisenloop


def on_node(node: heisenloop.Node, fn: Any) -> Any:
    """Run a synchronous function on *node* (disk access is node-local)."""

    async def call() -> Any:
        return fn()

    return node.spawn(call)


def test_page_cache_survives_process_crash_but_not_power_loss() -> None:
    async def main(sim: heisenloop.Simulation) -> tuple[bytes, bytes]:
        node = sim.add_node("a")
        disk = node.disk

        def write() -> None:
            disk.write_bytes("f", b"durable", sync=True)
            with disk.open("f", "ab") as f:
                f.write(b"+volatile")

        await on_node(node, write)
        node.restart()  # kill -9: the kernel keeps the page cache
        after_process_crash = await on_node(node, lambda: disk.read_bytes("f"))
        node.restart(hard=True)  # power failure: unsynced bytes are gone
        after_power_loss = await on_node(node, lambda: disk.read_bytes("f"))
        return after_process_crash, after_power_loss

    soft, hard = heisenloop.run(main, torn_writes=False)
    assert soft == b"durable+volatile"
    assert hard == b"durable"


def test_fsync_makes_contents_durable() -> None:
    async def main(sim: heisenloop.Simulation) -> bytes:
        node = sim.add_node("a")

        def write() -> None:
            node.disk.write_bytes("f", b"", sync=True)
            with node.disk.open("f", "ab") as f:
                f.write(b"abc")
                f.fsync()

        await on_node(node, write)
        node.restart(hard=True)
        return await on_node(node, lambda: node.disk.read_bytes("f"))  # type: ignore[no-any-return]

    assert heisenloop.run(main) == b"abc"


def test_new_files_need_a_directory_fsync() -> None:
    async def main(sim: heisenloop.Simulation) -> list[str]:
        node = sim.add_node("a")

        def write() -> None:
            node.disk.atomic_write("safe", b"tmp+fsync+rename+fsync(dir)")
            with node.disk.open("orphan", "wb") as f:
                f.write(b"contents are durable...")
                f.fsync()  # ...but the directory entry is not

        await on_node(node, write)
        node.restart(hard=True)
        return await on_node(node, node.disk.listdir)  # type: ignore[no-any-return]

    assert heisenloop.run(main) == ["safe"]


def _torn_survivor(seed: int) -> bytes:
    async def main(sim: heisenloop.Simulation) -> bytes:
        node = sim.add_node("a")

        def write() -> None:
            node.disk.write_bytes("log", b"HDR", sync=True)
            with node.disk.open("log", "ab") as f:
                f.write(b"0123456789")

        await on_node(node, write)
        node.restart(hard=True)
        return await on_node(node, lambda: node.disk.read_bytes("log"))  # type: ignore[no-any-return]

    return heisenloop.run(main, seed=seed)  # type: ignore[no-any-return]


def test_power_loss_can_tear_unsynced_appends() -> None:
    survivors = {_torn_survivor(seed) for seed in range(40)}
    assert all(b"HDR0123456789".startswith(s) for s in survivors)
    assert b"HDR" in survivors  # sometimes the whole tail is gone
    assert any(3 < len(s) < 13 for s in survivors)  # ...and sometimes it is torn


def test_bytes_that_survive_a_power_loss_stay_durable() -> None:
    # Regression test: torn bytes that survived one crash used to vanish at
    # the next one, because they were not marked durable.
    async def main(sim: heisenloop.Simulation) -> list[bytes]:
        node = sim.add_node("a")

        def write() -> None:
            node.disk.write_bytes("log", b"A", sync=True)
            with node.disk.open("log", "ab") as f:
                f.write(b"BCDEFGHIJK")

        await on_node(node, write)
        seen = []
        for _ in range(3):
            node.restart(hard=True)
            seen.append(await on_node(node, lambda: node.disk.read_bytes("log")))
        return seen

    for seed in range(30):
        first, second, third = heisenloop.run(main, seed=seed)
        assert first == second == third


def test_nodes_cannot_touch_each_others_disks() -> None:
    async def main(sim: heisenloop.Simulation) -> None:
        a, b = sim.add_node("a"), sim.add_node("b")
        with pytest.raises(PermissionError):
            await on_node(b, lambda: a.disk.read_bytes("x"))

    heisenloop.run(main)


def test_file_handles_die_with_their_incarnation() -> None:
    async def main(sim: heisenloop.Simulation) -> int:
        node = sim.add_node("a")
        handle = await on_node(node, lambda: node.disk.open("f", "wb"))
        node.restart()
        with pytest.raises(OSError) as info:
            handle.write(b"zombie write")
        return info.value.errno  # type: ignore[no-any-return]

    assert heisenloop.run(main) == errno.EBADF


def test_file_api_basics() -> None:
    async def main(sim: heisenloop.Simulation) -> None:
        node = sim.add_node("a")
        disk = node.disk

        def exercise() -> None:
            with pytest.raises(ValueError):
                disk.open("f", "w")  # text mode is not supported
            with disk.open("f", "w+b") as f:
                f.write(b"line one\nline two\n")
                f.seek(0)
                assert f.readline() == b"line one\n"
                assert f.read() == b"line two\n"
                f.truncate(4)
            assert disk.read_bytes("f") == b"line"
            with pytest.raises(FileExistsError):
                disk.open("f", "xb")
            disk.rename("f", "g")
            assert disk.listdir() == ["g"]
            assert disk.size("g") == 4
            disk.remove("g")
            assert not disk.exists("g")
            with pytest.raises(FileNotFoundError):
                disk.read_bytes("g")

        await on_node(node, exercise)

    heisenloop.run(main)
