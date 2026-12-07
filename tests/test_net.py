"""The simulated network: unmodified asyncio streams, faults and datagrams."""

from __future__ import annotations

import asyncio

import pytest

import heisenloop

PORT = 7


async def echo_server() -> None:
    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while line := await reader.readline():
                writer.write(line.upper())
                await writer.drain()
        except ConnectionError:
            pass
        finally:
            writer.close()

    server = await asyncio.start_server(handle, port=PORT)
    async with server:
        await server.serve_forever()


def test_tcp_round_trip_with_unmodified_asyncio_streams() -> None:
    async def main(sim: heisenloop.Simulation) -> list[bytes]:
        sim.add_node("srv", main=echo_server)
        await asyncio.sleep(0.01)
        reader, writer = await asyncio.open_connection("srv", PORT)
        replies = []
        for word in (b"a\n", b"bb\n", b"ccc\n"):
            writer.write(word)
            replies.append(await reader.readline())
        writer.close()
        await writer.wait_closed()
        return replies

    assert heisenloop.run(main) == [b"A\n", b"BB\n", b"CCC\n"]


def test_peer_addresses_look_real() -> None:
    async def main(sim: heisenloop.Simulation) -> tuple[str, str]:
        srv = sim.add_node("srv", main=echo_server)
        await asyncio.sleep(0.01)
        _, writer = await asyncio.open_connection("srv", PORT)
        peer = writer.get_extra_info("peername")
        writer.close()
        return peer[0], srv.ip

    peer_ip, srv_ip = heisenloop.run(main)
    assert peer_ip == srv_ip


def test_closed_port_refuses_connections() -> None:
    async def main(sim: heisenloop.Simulation) -> None:
        sim.add_node("srv")
        with pytest.raises(ConnectionRefusedError):
            await asyncio.open_connection("srv", 1234)

    heisenloop.run(main)


def test_latency_is_virtual_and_configurable() -> None:
    async def main(sim: heisenloop.Simulation) -> float:
        sim.add_node("srv", main=echo_server)
        await asyncio.sleep(0.01)
        reader, writer = await asyncio.open_connection("srv", PORT)
        sim.network.set_latency(0.05, 0.05)
        start = sim.now()
        writer.write(b"x\n")
        await reader.readline()
        writer.close()
        return sim.now() - start

    assert heisenloop.run(main) == pytest.approx(0.1, abs=1e-6)


def test_partition_delays_traffic_until_healed() -> None:
    async def main(sim: heisenloop.Simulation) -> bytes:
        sim.add_node("srv", main=echo_server)
        await asyncio.sleep(0.01)
        reader, writer = await asyncio.open_connection("srv", PORT)
        sim.network.partition(["driver"], ["srv"])
        assert not sim.network.reachable("driver", "srv")
        writer.write(b"ping\n")
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(reader.readline(), 2.0)
        sim.network.heal()
        line = await asyncio.wait_for(reader.readline(), 10.0)  # retransmission
        writer.close()
        return line

    assert heisenloop.run(main) == b"PING\n"


def test_process_crash_resets_connections() -> None:
    async def main(sim: heisenloop.Simulation) -> type[BaseException]:
        srv = sim.add_node("srv", main=echo_server)
        await asyncio.sleep(0.01)
        reader, writer = await asyncio.open_connection("srv", PORT)
        writer.write(b"hi\n")
        await reader.readline()
        srv.crash()
        try:
            await asyncio.wait_for(reader.readline(), 60)
        except Exception as exc:
            return type(exc)
        raise AssertionError("expected an error")

    assert issubclass(heisenloop.run(main), ConnectionResetError)


def test_power_loss_is_silent_until_tcp_gives_up() -> None:
    async def main(sim: heisenloop.Simulation) -> tuple[type[BaseException], float]:
        srv = sim.add_node("srv", main=echo_server)
        await asyncio.sleep(0.01)
        reader, writer = await asyncio.open_connection("srv", PORT)
        srv.crash(hard=True)
        start = sim.now()
        writer.write(b"anyone there?\n")
        try:
            await asyncio.wait_for(reader.readline(), 120)
        except Exception as exc:
            return type(exc), sim.now() - start
        raise AssertionError("expected an error")

    error, waited = heisenloop.run(main, network={"tcp_timeout": 30.0})
    assert not issubclass(error, ConnectionResetError)
    assert 25.0 <= waited <= 60.0


def test_restarted_node_serves_on_the_same_port() -> None:
    async def main(sim: heisenloop.Simulation) -> bytes:
        srv = sim.add_node("srv", main=echo_server)
        await asyncio.sleep(0.01)
        srv.crash()
        srv.start()
        await asyncio.sleep(0.01)
        reader, writer = await asyncio.open_connection("srv", PORT)
        writer.write(b"again\n")
        line = await reader.readline()
        writer.close()
        return line

    assert heisenloop.run(main) == b"AGAIN\n"


class _Collector(asyncio.DatagramProtocol):
    def __init__(self) -> None:
        self.received: list[bytes] = []

    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
        self.received.append(data)


def test_datagrams_can_be_lost_and_duplicated() -> None:
    sink = _Collector()

    async def receiver() -> None:
        loop = asyncio.get_running_loop()
        await loop.create_datagram_endpoint(lambda: sink, local_addr=("0.0.0.0", 53))
        await asyncio.Event().wait()

    async def main(sim: heisenloop.Simulation) -> None:
        sim.add_node("rx", main=receiver)
        await asyncio.sleep(0.01)
        transport, _ = await asyncio.get_running_loop().create_datagram_endpoint(
            asyncio.DatagramProtocol, remote_addr=("rx", 53)
        )
        for i in range(1000):
            transport.sendto(str(i).encode())
        await asyncio.sleep(1)
        transport.close()

    heisenloop.run(main, network={"udp_loss": 0.2, "udp_duplicate": 0.1})
    unique = set(sink.received)
    assert 700 < len(unique) < 900  # ~20% lost
    assert len(sink.received) > len(unique)  # some duplicated
