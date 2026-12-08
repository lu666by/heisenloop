"""Retries need idempotency keys -- and the keys need a reservation.

Real HTTP, unmodified libraries: a payments API (an aiohttp app) charges
cards through a bank (another aiohttp app), and a checkout client (httpx)
retries a request that has not answered within ``CLIENT_TIMEOUT`` seconds --
the standard advice.  Now and then the bank stalls (a GC pause), the first
attempt is still in flight when the client gives up, and the retry arrives
while the original is being processed.

``mode`` selects the payments API's protocol:

``no-key``
    Every attempt charges the card.  A timeout followed by a retry charges
    the customer twice.

``check-then-act``
    The client sends an ``Idempotency-Key`` and the API replays the stored
    response for a key it has seen -- but it stores the response only after
    the bank has answered.  A retry that arrives while the first attempt is
    still at the bank finds nothing stored and charges again.

``reserved``
    The key is reserved *before* the bank is called; a duplicate that arrives
    while the original is in flight waits for that same outcome.  (Stripe's
    API answers 409 Conflict here instead; either is safe.)

Run it::

    heisenloop explore examples.http_payments:no_key --seeds 100
    heisenloop explore examples.http_payments:check_then_act --seeds 100
    heisenloop explore examples.http_payments:reserved --seeds 1000
    python -m examples.http_payments      # all three, 200 seeds each
"""

from __future__ import annotations

import asyncio
import functools
import ssl
from collections import Counter
from typing import Any

import aiohttp
import httpx
from aiohttp import web

import heisenloop

CLIENT_TIMEOUT = 1.0  # seconds the checkout client waits before retrying
ATTEMPTS = 4
PAYMENTS = "http://payments:8080"
BANK = "http://bank:9000"
MODES = ("no-key", "check-then-act", "reserved")
# Built once: loading the CA bundle takes ~0.3 s, which httpx would otherwise
# pay for every client (and so for every seed).
TLS = ssl.create_default_context()


async def serve(app: web.Application, port: int) -> None:
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    await web.TCPSite(runner, port=port).start()
    await asyncio.Event().wait()  # serve until the node is crashed or the run ends


def bank_app(ledger: list[dict[str, Any]]) -> web.Application:
    """Moves money.  The ledger is the ground truth the scenario checks."""

    async def transfer(request: web.Request) -> web.Response:
        body = await request.json()
        await asyncio.sleep(heisenloop.rng().uniform(0.01, 0.05))  # talk to the card network
        ledger.append({**body, "t": round(asyncio.get_running_loop().time(), 4)})
        heisenloop.log("charged", order=body["order"], amount=body["amount"])
        return web.json_response({"transfer": len(ledger), "order": body["order"]})

    app = web.Application()
    app.router.add_post("/transfer", transfer)
    return app


async def payments_main(mode: str) -> None:
    session = aiohttp.ClientSession(BANK)
    stored: dict[str, dict[str, Any]] = {}  # check-then-act: key -> response
    inflight: dict[str, asyncio.Task[dict[str, Any]]] = {}  # reserved: key -> outcome

    async def pay(body: dict[str, Any]) -> dict[str, Any]:
        async with session.post("/transfer", json=body) as reply:
            reply.raise_for_status()
            return await reply.json()  # type: ignore[no-any-return]

    async def charge(request: web.Request) -> web.Response:
        body = await request.json()
        key = request.headers.get("Idempotency-Key")
        if mode == "no-key" or key is None:
            return web.json_response(await pay(body))
        if mode == "check-then-act":
            if key in stored:
                return web.json_response(stored[key])
            result = await pay(body)  # <- a duplicate can slip in while we wait here
            stored[key] = result
            return web.json_response(result)
        task = inflight.get(key)
        if task is None:  # reserve the key before doing any work
            task = inflight[key] = asyncio.ensure_future(pay(body))
        return web.json_response(await asyncio.shield(task))

    app = web.Application()
    app.router.add_post("/charge", charge)
    await serve(app, 8080)


async def checkout(
    client: httpx.AsyncClient, order: str, amount: int, mode: str
) -> dict[str, Any] | None:
    """Charge once, retrying on timeouts; ``None`` if every attempt failed."""
    headers = {} if mode == "no-key" else {"Idempotency-Key": f"checkout-{order}"}
    for attempt in range(1, ATTEMPTS + 1):
        heisenloop.log("attempt", order=order, attempt=attempt)
        try:
            reply = await client.post(
                "/charge", json={"order": order, "amount": amount}, headers=headers
            )
        except httpx.TransportError as exc:  # timeouts, resets, refused
            heisenloop.log("retry", order=order, error=type(exc).__name__)
            await asyncio.sleep(0.1 * 2**attempt)
            continue
        if reply.status_code == 200:
            return reply.json()  # type: ignore[no-any-return]
    return None


async def scenario(sim: heisenloop.Simulation, mode: str, orders: int = 8) -> None:
    if mode not in MODES:
        raise ValueError(f"mode must be one of {MODES}")
    ledger: list[dict[str, Any]] = []
    sim.add_node("bank", main=functools.partial(serve, bank_app(ledger), 9000))
    sim.add_node("payments", main=functools.partial(payments_main, mode))
    # The bank stalls now and then; the services never crash.
    nemesis = sim.nemesis(
        nodes=["bank"], faults=("pause",), interval=(0.2, 2.0), duration=(0.3, 2.5)
    )
    await asyncio.sleep(0.05)

    async def shopper(client: httpx.AsyncClient, i: int) -> tuple[str, dict[str, Any] | None]:
        await asyncio.sleep(sim.random.uniform(0, 3))
        order = f"o{i}"
        return order, await checkout(client, order, 10 * (i + 1), mode)

    async with httpx.AsyncClient(base_url=PAYMENTS, timeout=CLIENT_TIMEOUT, verify=TLS) as client:
        outcomes = await asyncio.gather(*(sim.spawn(shopper(client, i)) for i in range(orders)))
    nemesis.stop()
    await asyncio.sleep(10)  # let abandoned attempts that are still in flight land

    charges = Counter(entry["order"] for entry in ledger)
    for order, result in outcomes:
        n = charges[order]
        if n > 1 or (result is not None and n != 1):
            times = [entry["t"] for entry in ledger if entry["order"] == order]
            raise AssertionError(
                f"order {order} was charged {n} times (at t={times}); the client "
                f"{'got ' + repr(result) if result else 'gave up'}"
            )


async def no_key(sim: heisenloop.Simulation) -> None:
    await scenario(sim, "no-key")


async def check_then_act(sim: heisenloop.Simulation) -> None:
    await scenario(sim, "check-then-act")


async def reserved(sim: heisenloop.Simulation) -> None:
    await scenario(sim, "reserved")


TARGETS = (no_key, check_then_act, reserved)

if __name__ == "__main__":
    for target in TARGETS:
        report = heisenloop.explore(target, seeds=200, check_determinism=False, report_dir="off")
        first = report.failures[0].seed if report.failures else None
        print(
            f"{target.__name__:<15} first failing seed: {first}  "
            f"({report.summary().splitlines()[0]})"
        )
