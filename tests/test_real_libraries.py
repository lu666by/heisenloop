"""Unmodified aiohttp and httpx inside a simulation: no mocks, no adapters."""

from __future__ import annotations

import asyncio
import ssl
from typing import Any

import pytest

import heisenloop

aiohttp = pytest.importorskip("aiohttp")
httpx = pytest.importorskip("httpx")
web = pytest.importorskip("aiohttp.web")

TLS = ssl.create_default_context()  # httpx loads the CA bundle per client otherwise
DRIVER_IP = "10.0.255.254"


async def hello_server(keepalive_timeout: float = 75.0) -> None:
    async def hello(request: Any) -> Any:
        await asyncio.sleep(0.05)
        return web.json_response(
            {"t": asyncio.get_running_loop().time(), "peer": request.remote, "host": request.host}
        )

    app = web.Application()
    app.router.add_get("/hello", hello)
    runner = web.AppRunner(app, access_log=None, keepalive_timeout=keepalive_timeout)
    await runner.setup()
    await web.TCPSite(runner, port=8080).start()
    await asyncio.Event().wait()


def connects(sim: heisenloop.Simulation) -> int:
    return len(sim.trace.filter("net.connect", node="driver"))


def test_aiohttp_client_and_server_on_virtual_time() -> None:
    async def main(sim: heisenloop.Simulation) -> dict[str, Any]:
        sim.add_node("api", main=hello_server)
        await asyncio.sleep(0.1)
        async with aiohttp.ClientSession() as session, session.get("http://api:8080/hello") as r:
            assert r.status == 200
            return await r.json()  # type: ignore[no-any-return]

    body = heisenloop.run(main, seed=3)
    assert body["peer"] == DRIVER_IP
    assert body["host"] == "api:8080"
    assert 0.15 < body["t"] < 0.2  # 0.1 s of setup, a round trip, the 50 ms handler


def test_httpx_reuses_keepalive_connections() -> None:
    async def main(sim: heisenloop.Simulation) -> int:
        sim.add_node("api", main=hello_server)
        await asyncio.sleep(0.1)
        async with httpx.AsyncClient(verify=TLS) as client:
            for _ in range(3):
                r = await client.get("http://api:8080/hello")
                assert r.status_code == 200
                assert r.json()["peer"] == DRIVER_IP
        return connects(sim)

    assert heisenloop.run(main, seed=4) == 1


def test_httpx_notices_that_the_server_closed_an_idle_connection() -> None:
    async def main(sim: heisenloop.Simulation) -> int:
        sim.add_node("api", main=lambda: hello_server(keepalive_timeout=0.5))
        await asyncio.sleep(0.1)
        async with httpx.AsyncClient(verify=TLS) as client:
            assert (await client.get("http://api:8080/hello")).status_code == 200
            await asyncio.sleep(2)  # the server drops the idle connection meanwhile
            assert (await client.get("http://api:8080/hello")).status_code == 200
        return connects(sim)

    assert heisenloop.run(main, seed=5) == 2


def test_a_partition_times_out_httpx_and_healing_recovers() -> None:
    async def main(sim: heisenloop.Simulation) -> None:
        sim.add_node("api", main=hello_server)
        await asyncio.sleep(0.1)
        async with httpx.AsyncClient(verify=TLS, timeout=1.0) as client:
            sim.network.partition(["driver"], ["api"])
            started = sim.now()
            with pytest.raises(httpx.TimeoutException):
                await client.get("http://api:8080/hello")
            assert sim.now() - started == pytest.approx(1.0, abs=0.01)
            sim.network.heal()
            assert (await client.get("http://api:8080/hello")).status_code == 200

    heisenloop.run(main, seed=6)


def test_crashing_the_server_mid_request_resets_aiohttp() -> None:
    async def main(sim: heisenloop.Simulation) -> None:
        api = sim.add_node("api", main=hello_server)
        await asyncio.sleep(0.1)
        async with aiohttp.ClientSession() as session:
            request = asyncio.ensure_future(session.get("http://api:8080/hello"))
            await asyncio.sleep(0.03)  # the handler is sleeping now
            api.crash()
            with pytest.raises(aiohttp.ClientError):
                await request
            api.restart()
            await asyncio.sleep(0.1)
            async with session.get("http://api:8080/hello") as r:
                assert r.status == 200

    heisenloop.run(main, seed=7)


def test_unknown_hosts_fail_like_dns() -> None:
    async def main(sim: heisenloop.Simulation) -> None:
        async with httpx.AsyncClient(verify=TLS) as client:
            with pytest.raises(httpx.ConnectError, match="unknown host"):
                await client.get("http://nowhere:8080/")
        async with aiohttp.ClientSession() as session:
            with pytest.raises(aiohttp.ClientConnectorError):
                await session.get("http://nowhere:8080/")

    heisenloop.run(main, seed=8)


def test_aiodns_cannot_escape_the_simulation() -> None:
    pytest.importorskip("aiodns")

    async def main(sim: heisenloop.Simulation) -> None:
        with pytest.raises(heisenloop.NotSimulated, match="aiodns"):
            aiohttp.AsyncResolver()

    heisenloop.run(main, seed=9)


def test_the_http_example_is_deterministic() -> None:
    from examples import http_payments

    digest = heisenloop.check_determinism(http_payments.reserved, seed=11, runs=3)
    assert len(digest) == 32


@pytest.mark.parametrize("name", ["no_key", "check_then_act"])
def test_the_http_example_bugs_are_found_and_reproducible(name: str) -> None:
    from examples import http_payments

    report = heisenloop.explore(getattr(http_payments, name), seeds=100, report_dir="off")
    assert not report.ok
    failure = report.failures[0]
    assert failure.reproducible is True
    assert "was charged 2 times" in str(failure.exception)


def test_the_http_example_fix_holds() -> None:
    from examples import http_payments

    report = heisenloop.explore(http_payments.reserved, seeds=60, report_dir="off")
    assert report.ok, report.summary()
