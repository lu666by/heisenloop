"""The simulated network: TCP-like streams and UDP-like datagrams, with faults.

Streams behave like TCP as seen from asyncio:

* bytes arrive **in order, exactly once**, but are split and merged at
  arbitrary boundaries (so code that assumes "one write == one read" breaks,
  as it would in production);
* every segment has a random, per-link latency;
* during a **partition** segments are retransmitted with exponential backoff
  and delivered after the partition heals -- or, if it lasts longer than
  ``tcp_timeout``, the sender's connection fails with ``TimeoutError``.
  Stale messages arriving long after they were sent are a classic source of
  distributed-systems bugs, and this model produces them;
* a crashed process makes its kernel reset all connections
  (``ConnectionResetError`` on the peer); a crashed *machine* (``hard=True``)
  just goes silent;
* writing to a connection the peer has closed or forgotten (after a reboot)
  gets a reset, just like a real socket.

Datagram endpoints may lose, duplicate and reorder messages.

All of it is driven by the loop's virtual clock and the ``network`` random
streams, so it is fully deterministic for a given seed.
"""

from __future__ import annotations

import asyncio
import collections
import contextvars
import errno
import itertools
import socket
from collections.abc import Callable, Iterable
from typing import TYPE_CHECKING, Any

from ._context import CURRENT_INCARNATION
from ._errors import NotSimulated

if TYPE_CHECKING:
    from ._node import Incarnation, Node
    from ._sim import Simulation

__all__ = ["Network", "SimDatagramTransport", "SimServer", "SimTransport"]

_SYN, _SYNACK, _DATA, _FIN, _RST = "SYN", "SYNACK", "DATA", "FIN", "RST"
_LOOPBACK_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})
_ANY_HOSTS = frozenset({"", "0.0.0.0", "::"})


def _host_str(host: Any) -> Any:
    """Normalise a host name the way the OS resolver would see it.

    anyio (and so httpx) passes IDNA-encoded ``bytes``; URLs carry IPv6
    literals in brackets.
    """
    if isinstance(host, (bytes, bytearray)):
        try:
            return bytes(host).decode("idna")
        except UnicodeError:
            return bytes(host).decode("ascii", "backslashreplace")
    if isinstance(host, str) and len(host) > 2 and host[0] == "[" and host[-1] == "]":
        return host[1:-1]
    return host


def _names(nodes: Iterable[Any]) -> list[str]:
    return [n if isinstance(n, str) else n.name for n in nodes]


class _FakeSocket:
    """Just enough of a socket for ``server.sockets[0].getsockname()``."""

    family = socket.AF_INET
    proto = 0

    def __init__(
        self,
        local: tuple[str, int],
        peer: tuple[str, int] | None,
        kind: int,
        endpoint: _Endpoint | None = None,
    ) -> None:
        self._local = local
        self._peer = peer
        self.type = kind
        self._ep = endpoint

    def getsockname(self) -> tuple[str, int]:
        return self._local

    def getpeername(self) -> tuple[str, int]:
        if self._peer is None:
            raise OSError(errno.ENOTCONN, "Socket is not connected")
        return self._peer

    def setsockopt(self, *args: Any) -> None:
        return None

    def getsockopt(self, *args: Any) -> int:
        return 0

    def fileno(self) -> int:
        return -1

    def _heisenloop_readable(self) -> bool:
        """What ``select()`` would say: unread data, an EOF or a reset is waiting.

        httpcore asks this of idle keep-alive connections; with no real file
        descriptor it would otherwise assume every pooled connection is dead.
        """
        ep = self._ep
        if ep is None:
            return False
        return ep.state != "established" or ep.eof_received or bool(ep.backlog)

    def __repr__(self) -> str:
        return f"<simulated socket laddr={self._local} raddr={self._peer}>"


class _Segment:
    __slots__ = ("deliver_at", "id", "kind", "payload", "sent_at")

    def __init__(self, sid: int, kind: str, payload: bytes, sent_at: float, deliver_at: float):
        self.id = sid
        self.kind = kind
        self.payload = payload
        self.sent_at = sent_at
        self.deliver_at = deliver_at


class _Channel:
    """One direction of a connection: FIFO, delayed, retransmitted on loss."""

    __slots__ = (
        "blocked_since",
        "conn",
        "dst",
        "last_time",
        "net",
        "pump",
        "pump_at",
        "queue",
        "rto",
        "src",
        "to_server",
    )

    def __init__(self, net: Network, conn: _Connection, src: Node, dst: Node, to_server: bool):
        self.net = net
        self.conn = conn
        self.src = src
        self.dst = dst
        self.to_server = to_server
        self.queue: collections.deque[_Segment] = collections.deque()
        self.last_time = 0.0
        self.pump: asyncio.TimerHandle | None = None
        self.pump_at = 0.0
        self.blocked_since: float | None = None
        self.rto = net.rto_min

    def send(self, kind: str, payload: bytes = b"") -> None:
        net = self.net
        now = net.loop.time()
        when = max(now + net._latency(self.src, self.dst), self.last_time)
        self.last_time = when
        self.queue.append(_Segment(next(net._segment_ids), kind, payload, now, when))
        if self.blocked_since is None:
            self._arm(when)

    def _arm(self, when: float) -> None:
        if self.pump is not None:
            if self.pump_at <= when:
                return
            self.pump.cancel()
        self.pump_at = when
        self.pump = self.net.loop._call_at_internal(when, self._run, context=self.net._ctx)

    def _sender(self) -> _Endpoint | None:
        return self.conn.client if self.to_server else self.conn.server

    def _run(self) -> None:
        self.pump = None
        net = self.net
        now = net.loop.time()
        queue = self.queue
        while queue and queue[0].deliver_at <= now:
            if not net._link_open(self.src, self.dst):
                sender = self._sender()
                if sender is None or not sender.inc.alive:
                    queue.clear()  # nobody is left to retransmit
                    return
                if self.blocked_since is None:
                    self.blocked_since = now
                limit = net.connect_timeout if self.conn.handshaking else net.tcp_timeout
                if now - self.blocked_since >= limit:
                    net._give_up(self)
                    return
                self._arm(now + self.rto)
                self.rto = min(self.rto * 2, net.rto_max)
                return
            self.blocked_since = None
            self.rto = net.rto_min
            net._deliver(self, queue.popleft())
        if queue:
            self._arm(queue[0].deliver_at)


class _Connection:
    __slots__ = ("c2s", "client", "dst_node", "dst_port", "id", "s2c", "server")

    def __init__(self, net: Network, cid: int, client: _Endpoint, dst: Node, port: int):
        self.id = cid
        self.client = client
        self.server: _Endpoint | None = None
        self.dst_node = dst
        self.dst_port = port
        self.c2s = _Channel(net, self, client.node, dst, to_server=True)
        self.s2c = _Channel(net, self, dst, client.node, to_server=False)

    @property
    def handshaking(self) -> bool:
        return self.client.state == "connecting"


class _Endpoint:
    """One side of a simulated TCP connection."""

    def __init__(
        self,
        net: Network,
        side: str,
        inc: Incarnation,
        context: contextvars.Context,
        local: tuple[str, int],
        remote: tuple[str, int],
    ) -> None:
        self.net = net
        self.side = side
        self.inc = inc
        self.node = inc.node
        self.context = context
        self.local = local
        self.remote = remote
        self.conn: _Connection = None  # type: ignore[assignment]
        self.state = "connecting"
        self.closing = False
        self.eof_sent = False
        self.eof_received = False
        self.reading_paused = False
        self.backlog: list[bytes | None] = []
        self.protocol: Any = None
        self.transport: SimTransport | None = None
        self.protocol_factory: Callable[[], Any] | None = None
        self.connect_fut: asyncio.Future[Any] | None = None
        self.listener: _Listener | None = None
        self.lost_called = False

    @property
    def out(self) -> _Channel:
        return self.conn.c2s if self.side == "client" else self.conn.s2c

    @property
    def key(self) -> tuple[int, str]:
        return (self.conn.id, self.side)

    # ------------------------------------------------ inbound (callbacks)
    def _on_accept(self) -> None:
        listener = self.listener
        assert listener is not None
        if self.state != "connecting" or not listener.server.is_serving():
            self.state = "closed"
            self.net._unregister(self)
            self.out.send(_RST)
            return
        self.state = "established"
        self.protocol = listener.factory()
        self.transport = SimTransport(self)
        listener.server._attach(self)
        self.out.send(_SYNACK)
        self.net.sim.trace.record(
            "net.accept", self.node.name, conn=self.conn.id, peer=self.conn.client.node.name
        )
        self.protocol.connection_made(self.transport)

    def _on_synack(self) -> None:
        fut = self.connect_fut
        if self.state != "connecting" or fut is None or fut.done():
            return
        self.state = "established"
        if self.protocol_factory is None:
            # loop.sock_connect(): the protocol arrives later, through
            # create_connection(sock=...).  Inbound data waits in the backlog.
            fut.set_result(None)
            return
        try:
            self.protocol = self.protocol_factory()
            self.transport = SimTransport(self)
            self.protocol.connection_made(self.transport)
        except BaseException as exc:
            self.state = "closed"
            self.net._unregister(self)
            self.out.send(_RST)
            fut.set_exception(exc)
            return
        fut.set_result((self.transport, self.protocol))

    def _on_data(self, payload: bytes) -> None:
        if self.state != "established" or self.eof_received:
            return
        if self.reading_paused or self.protocol is None:
            self.backlog.append(payload)
            return
        self.protocol.data_received(payload)

    def _on_fin(self) -> None:
        if self.state != "established" or self.eof_received:
            return
        if self.reading_paused or self.protocol is None:
            self.backlog.append(None)
            return
        self._handle_eof()

    def _handle_eof(self) -> None:
        self.eof_received = True
        keep_open = self.protocol.eof_received()
        if not keep_open and self.transport is not None:
            self.transport.close()

    def _on_rst(self) -> None:
        if self.state == "connecting":
            self.state = "closed"
            self.net._unregister(self)
            fut = self.connect_fut
            if fut is not None and not fut.done():
                host, port = self.remote
                fut.set_exception(
                    ConnectionRefusedError(
                        errno.ECONNREFUSED,
                        f"Connect call failed ({host!r}, {port}) [heisenloop: refused]",
                    )
                )
            return
        if self.state == "established":
            self._finish(ConnectionResetError(errno.ECONNRESET, "Connection reset by peer"))

    def _drain_backlog(self) -> None:
        while (
            self.backlog
            and not self.reading_paused
            and self.state == "established"
            and self.protocol is not None
        ):
            item = self.backlog.pop(0)
            if item is None:
                self._handle_eof()
            else:
                self.protocol.data_received(item)

    # ----------------------------------------------- outbound (transport)
    def write(self, data: bytes) -> None:
        if self.eof_sent and not self.closing:
            raise RuntimeError("Cannot call write() after write_eof()")
        if self.state != "established" or self.closing or not data:
            return
        for chunk in self.net._fragment(data):
            self.out.send(_DATA, chunk)

    def write_eof(self) -> None:
        if self.eof_sent or self.state != "established" or self.closing:
            return
        self.eof_sent = True
        self.out.send(_FIN)

    def close(self) -> None:
        if self.closing or self.state == "closed":
            self.closing = True
            return
        self.closing = True
        if self.state == "established" and not self.eof_sent:
            self.eof_sent = True
            self.out.send(_FIN)
        self._finish(None)

    def abort(self) -> None:
        if self.state == "closed":
            self.closing = True
            return
        self.closing = True
        if self.state == "established":
            self.out.send(_RST)
        self._finish(None)

    def pause_reading(self) -> None:
        if self.state == "established":
            self.reading_paused = True

    def resume_reading(self) -> None:
        if not self.reading_paused:
            return
        self.reading_paused = False
        if self.backlog:
            self.net.loop.call_soon(self._drain_backlog, context=self.context)

    def _finish(self, exc: BaseException | None) -> None:
        """Move to CLOSED and schedule ``connection_lost`` exactly once."""
        was_established = self.state == "established"
        self.state = "closed"
        self.closing = True
        self.backlog = []
        self.net._unregister(self)
        if exc is not None:
            self.net.sim.trace.record(
                "net.reset" if isinstance(exc, ConnectionResetError) else "net.timeout",
                self.node.name,
                conn=self.conn.id,
                error=type(exc).__name__,
            )
        if was_established and not self.lost_called and self.protocol is not None:
            self.lost_called = True
            self.net.loop.call_soon(self._call_connection_lost, exc, context=self.context)

    def _call_connection_lost(self, exc: BaseException | None) -> None:
        try:
            self.protocol.connection_lost(exc)
        finally:
            if self.listener is not None:
                self.listener.server._detach(self)


class SimTransport(asyncio.Transport):
    """The transport handed to protocols for simulated TCP connections."""

    def __init__(self, endpoint: _Endpoint) -> None:
        super().__init__()
        self._ep = endpoint

    def __repr__(self) -> str:
        ep = self._ep
        return (
            f"<SimTransport {ep.local[0]}:{ep.local[1]}->{ep.remote[0]}:{ep.remote[1]} {ep.state}>"
        )

    def get_extra_info(self, name: str, default: Any = None) -> Any:
        ep = self._ep
        if name == "peername":
            return ep.remote
        if name == "sockname":
            return ep.local
        if name == "socket":
            return _FakeSocket(ep.local, ep.remote, socket.SOCK_STREAM, ep)
        if name == "heisenloop.connection":
            return ep.conn.id
        return default

    def is_closing(self) -> bool:
        return self._ep.closing or self._ep.state == "closed"

    def close(self) -> None:
        self._ep.close()

    def abort(self) -> None:
        self._ep.abort()

    def write(self, data: Any) -> None:
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise TypeError(
                f"data argument must be a bytes-like object, not {type(data).__name__!r}"
            )
        self._ep.write(bytes(data))

    def writelines(self, list_of_data: Iterable[Any]) -> None:
        self.write(b"".join(bytes(d) for d in list_of_data))

    def write_eof(self) -> None:
        self._ep.write_eof()

    def can_write_eof(self) -> bool:
        return True

    def pause_reading(self) -> None:
        self._ep.pause_reading()

    def resume_reading(self) -> None:
        self._ep.resume_reading()

    def is_reading(self) -> bool:
        return self._ep.state == "established" and not self._ep.reading_paused

    def set_write_buffer_limits(self, high: int | None = None, low: int | None = None) -> None:
        return None

    def get_write_buffer_size(self) -> int:
        return 0

    def get_write_buffer_limits(self) -> tuple[int, int]:
        return (0, 0)

    def set_protocol(self, protocol: asyncio.BaseProtocol) -> None:
        self._ep.protocol = protocol

    def get_protocol(self) -> asyncio.BaseProtocol:
        return self._ep.protocol


class _Listener:
    __slots__ = ("context", "factory", "inc", "loopback_only", "node", "port", "server", "serving")

    def __init__(
        self,
        node: Node,
        inc: Incarnation,
        port: int,
        factory: Callable[[], Any],
        context: contextvars.Context,
        server: SimServer,
        loopback_only: bool,
    ):
        self.node = node
        self.inc = inc
        self.port = port
        self.factory = factory
        self.context = context
        self.server = server
        self.serving = False
        self.loopback_only = loopback_only


class SimServer(asyncio.AbstractServer):
    """Returned by ``loop.create_server`` / ``asyncio.start_server`` in a simulation."""

    def __init__(self, net: Network) -> None:
        self._net = net
        self._loop = net.loop
        self._listener: _Listener = None  # type: ignore[assignment]
        self._clients: dict[tuple[int, str], _Endpoint] = {}
        self._waiters: list[asyncio.Future[None]] | None = []
        self._closed = False
        self._serving_forever_fut: asyncio.Future[None] | None = None

    def __repr__(self) -> str:
        lst = self._listener
        return f"<SimServer {lst.node.name}:{lst.port} serving={self.is_serving()}>"

    def get_loop(self) -> asyncio.AbstractEventLoop:
        return self._loop

    def is_serving(self) -> bool:
        return not self._closed and self._listener.serving and self._listener.inc.alive

    @property
    def sockets(self) -> tuple[_FakeSocket, ...]:
        if self._closed:
            return ()
        lst = self._listener
        return (_FakeSocket((lst.node.ip, lst.port), None, socket.SOCK_STREAM),)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._listener.serving = False
        self._net._unlisten(self._listener)
        fut = self._serving_forever_fut
        if fut is not None and not fut.done():
            fut.cancel()
            self._serving_forever_fut = None
        if not self._clients:
            self._wakeup()

    def close_clients(self) -> None:
        for ep in list(self._clients.values()):
            ep.close()

    def abort_clients(self) -> None:
        for ep in list(self._clients.values()):
            ep.abort()

    async def start_serving(self) -> None:
        if self._closed:
            raise RuntimeError(f"server {self!r} is closed")
        self._listener.serving = True
        await asyncio.sleep(0)

    async def serve_forever(self) -> None:
        if self._serving_forever_fut is not None:
            raise RuntimeError(f"server {self!r} is already being awaited on serve_forever()")
        if self._closed:
            raise RuntimeError(f"server {self!r} is closed")
        self._listener.serving = True
        self._serving_forever_fut = self._loop.create_future()
        try:
            await self._serving_forever_fut
        except asyncio.CancelledError:
            try:
                self.close()
                await self.wait_closed()
            finally:
                raise
        finally:
            self._serving_forever_fut = None

    async def wait_closed(self) -> None:
        if self._waiters is None:
            return
        waiter = self._loop.create_future()
        self._waiters.append(waiter)
        await waiter

    def _attach(self, ep: _Endpoint) -> None:
        self._clients[ep.key] = ep

    def _detach(self, ep: _Endpoint) -> None:
        self._clients.pop(ep.key, None)
        if not self._clients and self._closed:
            self._wakeup()

    def _wakeup(self) -> None:
        waiters, self._waiters = self._waiters, None
        for waiter in waiters or ():
            if not waiter.done():
                waiter.set_result(None)


class _DatagramEndpoint:
    __slots__ = (
        "closed",
        "context",
        "inc",
        "net",
        "node",
        "port",
        "protocol",
        "remote",
        "transport",
    )

    def __init__(
        self,
        net: Network,
        inc: Incarnation,
        port: int,
        remote: tuple[str, int] | None,
        context: contextvars.Context,
    ):
        self.net = net
        self.inc = inc
        self.node = inc.node
        self.port = port
        self.remote = remote
        self.context = context
        self.closed = False
        self.protocol: Any = None
        self.transport: SimDatagramTransport | None = None

    def _receive(self, data: bytes, addr: tuple[str, int]) -> None:
        if not self.closed:
            self.protocol.datagram_received(data, addr)


class SimDatagramTransport(asyncio.DatagramTransport):
    """Transport for simulated datagram endpoints (UDP-like)."""

    def __init__(self, endpoint: _DatagramEndpoint) -> None:
        super().__init__()
        self._ep = endpoint

    def get_extra_info(self, name: str, default: Any = None) -> Any:
        ep = self._ep
        if name == "sockname":
            return (ep.node.ip, ep.port)
        if name == "peername":
            return ep.remote if ep.remote is not None else default
        if name == "socket":
            return _FakeSocket((ep.node.ip, ep.port), ep.remote, socket.SOCK_DGRAM)
        return default

    def sendto(self, data: Any, addr: Any = None) -> None:
        ep = self._ep
        if ep.closed:
            return
        target = ep.remote
        if addr is not None:
            node = ep.net._resolve(addr[0], ep.node)
            normalized = (node.ip, int(addr[1]))
            if target is not None and normalized != target:
                raise ValueError(f"Invalid address: must be None or {target}")
            target = normalized
        if target is None:
            raise ValueError("no destination: pass addr= or create the endpoint with remote_addr")
        ep.net._send_datagram(ep, bytes(data), target)

    def is_closing(self) -> bool:
        return self._ep.closed

    def close(self) -> None:
        ep = self._ep
        if ep.closed:
            return
        ep.closed = True
        ep.net._udp.pop((ep.node.name, ep.port), None)
        ep.net.loop.call_soon(ep.protocol.connection_lost, None, context=ep.context)

    def abort(self) -> None:
        self.close()

    def get_write_buffer_size(self) -> int:
        return 0


class Network:
    """The network that connects all nodes of a :class:`~heisenloop.Simulation`.

    Fault injection API (all deterministic, all effective immediately)::

        sim.network.partition(["n1"], ["n2", "n3"])   # split brain
        sim.network.isolate("n1")                      # cut one node off
        sim.network.block("n1", "n2", symmetric=False) # one-way link failure
        sim.network.clog("n1", "n2", 5.0)              # hold traffic for 5s
        sim.network.heal()                             # undo all of the above
        sim.network.set_latency(0.010, 0.250)          # slow everything down
    """

    def __init__(
        self,
        sim: Simulation,
        *,
        latency: tuple[float, float] = (0.0005, 0.005),
        loopback_latency: float = 0.00002,
        fragment: bool = True,
        max_fragments: int = 4,
        connect_timeout: float = 10.0,
        tcp_timeout: float = 30.0,
        rto_min: float = 0.2,
        rto_max: float = 5.0,
        udp_loss: float = 0.0,
        udp_duplicate: float = 0.0,
    ) -> None:
        self.sim = sim
        self.loop = sim.loop
        self._check_latency(latency)
        self.latency = (float(latency[0]), float(latency[1]))
        self.loopback_latency = float(loopback_latency)
        self.fragment = fragment
        self.max_fragments = max(2, int(max_fragments))
        self.connect_timeout = float(connect_timeout)
        self.tcp_timeout = float(tcp_timeout)
        self.rto_min = float(rto_min)
        self.rto_max = float(rto_max)
        self.udp_loss = float(udp_loss)
        self.udp_duplicate = float(udp_duplicate)
        self._latency_rng = sim.rng["network.latency"]
        self._fragment_rng = sim.rng["network.fragment"]
        self._udp_rng = sim.rng["network.udp"]
        self._blocked: set[tuple[str, str]] = set()
        self._clogged: dict[tuple[str, str], float] = {}
        self._link_latency: dict[tuple[str, str], tuple[float, float]] = {}
        self._listeners: dict[tuple[str, int], _Listener] = {}
        self._udp: dict[tuple[str, int], _DatagramEndpoint] = {}
        self._endpoints: dict[tuple[int, str], _Endpoint] = {}
        # Raw sockets "connected" with loop.sock_connect(), waiting to be
        # adopted by create_connection(sock=...).  Keyed by id(); the socket
        # is kept alive so the id cannot be reused meanwhile.
        self._socket_conns: dict[int, tuple[Any, _Endpoint]] = {}
        self._conn_ids = itertools.count(1)
        self._segment_ids = itertools.count(1)
        self._ctx = contextvars.Context()
        self.bytes_delivered = 0
        self.segments_delivered = 0

    def __repr__(self) -> str:
        return (
            f"<Network latency={self.latency} connections={len(self._endpoints)} "
            f"blocked_links={len(self._blocked)}>"
        )

    @staticmethod
    def _check_latency(latency: tuple[float, float]) -> None:
        lo, hi = latency
        if lo < 0 or hi < lo:
            raise ValueError(f"latency must be (low, high) with 0 <= low <= high, got {latency!r}")

    # ---------------------------------------------------- fault injection
    def partition(self, *groups: Iterable[Any]) -> None:
        """Block all traffic between nodes of different *groups*."""
        named = [_names(g) for g in groups]
        for i, gi in enumerate(named):
            for gj in named[i + 1 :]:
                for a in gi:
                    for b in gj:
                        self._blocked.add((a, b))
                        self._blocked.add((b, a))
        self.sim.trace.record("net.partition", None, groups=[sorted(g) for g in named])

    def isolate(self, node: Any) -> None:
        """Cut *node* off from every other node (both directions)."""
        name = _names([node])[0]
        others = [n for n in self.sim._all_node_names() if n != name]
        for other in others:
            self._blocked.add((name, other))
            self._blocked.add((other, name))
        self.sim.trace.record("net.isolate", name)

    def block(self, a: Any, b: Any, *, symmetric: bool = True) -> None:
        """Drop traffic from *a* to *b* (and back, if *symmetric*)."""
        x, y = _names([a, b])
        self._blocked.add((x, y))
        if symmetric:
            self._blocked.add((y, x))
        self.sim.trace.record("net.block", None, src=x, dst=y, symmetric=symmetric)

    def unblock(self, a: Any, b: Any, *, symmetric: bool = True) -> None:
        x, y = _names([a, b])
        self._blocked.discard((x, y))
        if symmetric:
            self._blocked.discard((y, x))
        self.sim.trace.record("net.unblock", None, src=x, dst=y, symmetric=symmetric)

    def clog(self, a: Any, b: Any, duration: float, *, symmetric: bool = False) -> None:
        """Hold all traffic from *a* to *b* for *duration* seconds."""
        x, y = _names([a, b])
        until = self.loop.time() + duration
        self._clogged[(x, y)] = max(until, self._clogged.get((x, y), 0.0))
        if symmetric:
            self._clogged[(y, x)] = max(until, self._clogged.get((y, x), 0.0))
        self.sim.trace.record("net.clog", None, src=x, dst=y, duration=duration)

    def heal(self) -> None:
        """Remove every partition, block and clog."""
        self._blocked.clear()
        self._clogged.clear()
        self.sim.trace.record("net.heal", None)

    def set_latency(
        self,
        low: float,
        high: float,
        *,
        between: tuple[Any, Any] | None = None,
        symmetric: bool = True,
    ) -> None:
        """Change the latency distribution, globally or for one link."""
        self._check_latency((low, high))
        if between is None:
            self.latency = (float(low), float(high))
        else:
            x, y = _names(between)
            self._link_latency[(x, y)] = (float(low), float(high))
            if symmetric:
                self._link_latency[(y, x)] = (float(low), float(high))
        self.sim.trace.record(
            "net.latency", None, low=low, high=high, link=list(_names(between)) if between else None
        )

    def reachable(self, a: Any, b: Any) -> bool:
        """Would a packet sent from *a* to *b* right now be delivered?"""
        x, y = _names([a, b])
        return self._link_open(self.sim._node_by_name(x), self.sim._node_by_name(y))

    # ----------------------------------------------------------- helpers
    def _link_open(self, src: Node, dst: Node) -> bool:
        if not dst.up:
            return False
        if src is dst:
            return True
        key = (src.name, dst.name)
        if key in self._blocked:
            return False
        until = self._clogged.get(key)
        return not (until is not None and until > self.loop.time())

    def _latency(self, src: Node, dst: Node) -> float:
        if src is dst:
            return self.loopback_latency
        lo, hi = self._link_latency.get((src.name, dst.name), self.latency)
        return lo + (hi - lo) * self._latency_rng.random()

    def _fragment(self, data: bytes) -> list[bytes]:
        if not self.fragment or len(data) < 2:
            return [data]
        rng = self._fragment_rng
        if rng.random() < 0.5:
            return [data]
        pieces = rng.randint(2, min(self.max_fragments, len(data)))
        cuts = sorted(rng.sample(range(1, len(data)), pieces - 1))
        bounds = [0, *cuts, len(data)]
        return [data[bounds[i] : bounds[i + 1]] for i in range(len(bounds) - 1)]

    def _caller_incarnation(self) -> Incarnation:
        inc = CURRENT_INCARNATION.get()
        return inc if inc is not None else self.sim._driver_incarnation()

    def _resolve(self, host: Any, src: Node) -> Node:
        host = _host_str(host)
        if host is None or host in _LOOPBACK_HOSTS or host in _ANY_HOSTS:
            return src
        node = self.sim._node_by_address(str(host))
        if node is None:
            raise socket.gaierror(socket.EAI_NONAME, f"[heisenloop] unknown host {host!r}")
        return node

    def _register(self, ep: _Endpoint) -> None:
        self._endpoints[ep.key] = ep

    def _unregister(self, ep: _Endpoint) -> None:
        if ep.conn is not None:
            self._endpoints.pop(ep.key, None)

    def _unlisten(self, listener: _Listener) -> None:
        key = (listener.node.name, listener.port)
        if self._listeners.get(key) is listener:
            del self._listeners[key]

    # ------------------------------------------------------- name lookup
    def getaddrinfo(
        self, host: Any, port: Any, family: int, type: int, proto: int, flags: int
    ) -> list[tuple[Any, ...]]:
        host = _host_str(host)
        src = self._caller_incarnation().node
        node = self._resolve(host, src)
        ip = "127.0.0.1" if host in _LOOPBACK_HOSTS else node.ip
        kinds = [type] if type else [socket.SOCK_STREAM, socket.SOCK_DGRAM]
        out = []
        for kind in kinds:
            proto_num = socket.IPPROTO_UDP if kind == socket.SOCK_DGRAM else socket.IPPROTO_TCP
            out.append((socket.AF_INET, kind, proto_num, "", (ip, int(port or 0))))
        return out

    def getnameinfo(self, sockaddr: Any, flags: int) -> tuple[str, str]:
        node = self.sim._node_by_address(str(sockaddr[0]))
        if node is None:
            raise socket.gaierror(
                socket.EAI_NONAME, f"[heisenloop] unknown address {sockaddr[0]!r}"
            )
        return node.name, str(sockaddr[1])

    # ------------------------------------------------------------ streams
    async def connect(
        self, protocol_factory: Callable[[], Any], host: Any, port: Any, *, local_addr: Any = None
    ) -> tuple[SimTransport, Any]:
        client, fut = self._start_connect(protocol_factory, host, port, local_addr)
        return await self._await_connect(client, fut)  # type: ignore[no-any-return,unused-ignore]

    async def connect_socket(self, sock: Any, address: Any) -> None:
        """``loop.sock_connect()``: do the handshake now, attach a protocol later.

        aiohttp (through aiohappyeyeballs) connects a raw socket and then hands
        it to ``create_connection(sock=...)``.  The real socket is never
        connected: it only names the simulated connection until it is adopted.
        """
        if getattr(sock, "type", None) != socket.SOCK_STREAM:
            raise NotSimulated(
                "loop.sock_connect() is simulated for TCP (SOCK_STREAM) sockets only"
            )
        if id(sock) in self._socket_conns:
            raise OSError(errno.EISCONN, "Socket is already connected")
        client, fut = self._start_connect(None, address[0], address[1], None)
        await self._await_connect(client, fut)
        self._socket_conns[id(sock)] = (sock, client)

    def adopt_socket(
        self, sock: Any, protocol_factory: Callable[[], Any]
    ) -> tuple[SimTransport, Any]:
        """``create_connection(sock=...)`` for a socket from :meth:`connect_socket`."""
        entry = self._socket_conns.pop(id(sock), None)
        if entry is None or entry[0] is not sock:
            raise NotSimulated(
                "create_connection(sock=...) only accepts a socket that was connected with "
                "loop.sock_connect() inside the simulation; real sockets cannot take part"
            )
        ep = entry[1]
        if ep.state != "established":
            raise ConnectionResetError(errno.ECONNRESET, "Connection reset by peer")
        ep.protocol = protocol_factory()
        ep.transport = SimTransport(ep)
        ep.protocol.connection_made(ep.transport)
        if ep.backlog and not ep.reading_paused:
            self.loop.call_soon(ep._drain_backlog, context=ep.context)
        try:
            sock.close()  # it was only ever a name for the simulated connection
        except OSError:  # pragma: no cover - closing an unconnected socket
            pass
        return ep.transport, ep.protocol

    def _start_connect(
        self, protocol_factory: Callable[[], Any] | None, host: Any, port: Any, local_addr: Any
    ) -> tuple[_Endpoint, asyncio.Future[Any]]:
        if port is None:
            raise ValueError("port is required")
        inc = self._caller_incarnation()
        src = inc.node
        dst = self._resolve(host, src)
        port = int(port)
        local_port = int(local_addr[1]) if local_addr and local_addr[1] else src._next_port()
        client = _Endpoint(
            self, "client", inc, contextvars.copy_context(), (src.ip, local_port), (dst.ip, port)
        )
        conn = _Connection(self, next(self._conn_ids), client, dst, port)
        client.conn = conn
        client.protocol_factory = protocol_factory
        fut: asyncio.Future[Any] = self.loop.create_future()
        client.connect_fut = fut
        self._register(client)
        self.sim.trace.record("net.connect", src.name, conn=conn.id, dst=dst.name, port=port)
        conn.c2s.send(_SYN)
        return client, fut

    async def _await_connect(self, client: _Endpoint, fut: asyncio.Future[Any]) -> Any:
        try:
            return await fut
        except BaseException:
            if client.state == "connecting":
                # e.g. cancelled by asyncio.wait_for(): abandon the half-open
                # connection so the server side gets reset instead of leaking.
                client.state = "closed"
                self._unregister(client)
                client.conn.c2s.send(_RST)
            elif client.state == "established":
                # Cancelled after the handshake completed: like asyncio, close
                # the transport instead of leaking an orphaned connection.
                if client.protocol is None:
                    client.abort()
                else:
                    client.close()
            raise

    async def listen(
        self,
        protocol_factory: Callable[[], Any],
        host: Any,
        port: Any,
        *,
        start_serving: bool = True,
    ) -> SimServer:
        inc = self._caller_incarnation()
        node = inc.node
        hosts = [_host_str(h) for h in (host if isinstance(host, (list, tuple)) else [host])]
        loopback_only = all(h in _LOOPBACK_HOSTS for h in hosts if h is not None) and any(
            h is not None for h in hosts
        )
        for h in hosts:
            if h is None or h in _LOOPBACK_HOSTS or h in _ANY_HOSTS:
                continue
            if self.sim._node_by_address(str(h)) is not node:
                raise OSError(
                    errno.EADDRNOTAVAIL,
                    f"[heisenloop] cannot bind to {h!r}: it is not an address of {node.name}",
                )
        if not port:
            port = node._next_port()
            while (node.name, port) in self._listeners:
                port = node._next_port()
        port = int(port)
        existing = self._listeners.get((node.name, port))
        if existing is not None and existing.inc.alive:
            raise OSError(
                errno.EADDRINUSE, f"[heisenloop] address already in use: {node.name}:{port}"
            )
        server = SimServer(self)
        listener = _Listener(
            node, inc, port, protocol_factory, contextvars.copy_context(), server, loopback_only
        )
        server._listener = listener
        listener.serving = start_serving
        self._listeners[(node.name, port)] = listener
        self.sim.trace.record("net.listen", node.name, port=port)
        return server

    def _deliver(self, channel: _Channel, seg: _Segment) -> None:
        conn = channel.conn
        self.segments_delivered += 1
        self.bytes_delivered += len(seg.payload)
        self.sim.trace.record(
            "net.msg",
            channel.dst.name,
            src=channel.src.name,
            conn=conn.id,
            seg=seg.id,
            kind=seg.kind,
            size=len(seg.payload),
            sent=seg.sent_at,
        )
        if seg.kind == _SYN:
            self._on_syn(conn)
            return
        ep = conn.server if channel.to_server else conn.client
        if ep is None or ep.state == "closed" or not ep.inc.alive:
            if seg.kind in (_DATA, _SYNACK):
                # The receiving machine has no such connection (anymore).
                reverse = conn.s2c if channel.to_server else conn.c2s
                reverse.send(_RST)
            return
        loop = self.loop
        if seg.kind == _DATA:
            loop.call_soon(ep._on_data, seg.payload, context=ep.context)
        elif seg.kind == _SYNACK:
            loop.call_soon(ep._on_synack, context=ep.context)
        elif seg.kind == _FIN:
            loop.call_soon(ep._on_fin, context=ep.context)
        elif seg.kind == _RST:
            loop.call_soon(ep._on_rst, context=ep.context)

    def _on_syn(self, conn: _Connection) -> None:
        dst = conn.dst_node
        listener = self._listeners.get((dst.name, conn.dst_port))
        client = conn.client
        if (
            listener is None
            or not listener.serving
            or not listener.inc.alive
            or (listener.loopback_only and client.node is not dst)
        ):
            self.sim.trace.record("net.refused", dst.name, conn=conn.id, port=conn.dst_port)
            conn.s2c.send(_RST)
            return
        if conn.server is not None:
            return
        server_ep = _Endpoint(
            self,
            "server",
            listener.inc,
            listener.context.copy(),
            (dst.ip, conn.dst_port),
            client.local,
        )
        server_ep.conn = conn
        server_ep.listener = listener
        conn.server = server_ep
        self._register(server_ep)
        self.loop.call_soon(server_ep._on_accept, context=server_ep.context)

    def _give_up(self, channel: _Channel) -> None:
        conn = channel.conn
        channel.queue.clear()
        channel.blocked_since = None
        client = conn.client
        if conn.handshaking:
            client.state = "closed"
            self._unregister(client)
            fut = client.connect_fut
            self.sim.trace.record("net.timeout", client.node.name, conn=conn.id, phase="connect")
            if fut is not None and not fut.done():
                host, port = client.remote
                self.loop.call_soon(
                    _set_exception_unless_done,
                    fut,
                    TimeoutError(
                        errno.ETIMEDOUT, f"[heisenloop] connect to {host}:{port} timed out"
                    ),
                    context=client.context,
                )
            return
        sender = channel._sender()
        if sender is not None and sender.state == "established":
            sender._finish(
                TimeoutError(errno.ETIMEDOUT, "[heisenloop] connection timed out: peer unreachable")
            )

    def _on_crash(self, node: Node, inc: Incarnation, *, hard: bool) -> None:
        for key, listener in list(self._listeners.items()):
            if listener.inc is inc:
                del self._listeners[key]
                listener.serving = False
                listener.server._closed = True
        for key, dep in list(self._udp.items()):
            if dep.inc is inc:
                del self._udp[key]
                dep.closed = True
        for ep in list(self._endpoints.values()):
            if ep.inc is not inc:
                continue
            was_established = ep.state == "established"
            ep.state = "closed"
            ep.closing = True
            self._unregister(ep)
            if was_established and not hard:
                ep.out.send(_RST)  # the kernel resets connections of a dead process

    # ---------------------------------------------------------- datagrams
    async def datagram_endpoint(
        self, protocol_factory: Callable[[], Any], local_addr: Any, remote_addr: Any
    ) -> tuple[SimDatagramTransport, Any]:
        inc = self._caller_incarnation()
        node = inc.node
        port = int(local_addr[1]) if local_addr and local_addr[1] else 0
        if not port:
            port = node._next_port()
            while (node.name, port) in self._udp:
                port = node._next_port()
        existing = self._udp.get((node.name, port))
        if existing is not None and existing.inc.alive and not existing.closed:
            raise OSError(
                errno.EADDRINUSE, f"[heisenloop] address already in use: {node.name}:{port}/udp"
            )
        remote = None
        if remote_addr is not None:
            rnode = self._resolve(remote_addr[0], node)
            remote = (rnode.ip, int(remote_addr[1]))
        ep = _DatagramEndpoint(self, inc, port, remote, contextvars.copy_context())
        ep.protocol = protocol_factory()
        ep.transport = SimDatagramTransport(ep)
        self._udp[(node.name, port)] = ep
        self.sim.trace.record("net.udp_bind", node.name, port=port)
        ep.protocol.connection_made(ep.transport)
        return ep.transport, ep.protocol

    def _send_datagram(self, ep: _DatagramEndpoint, data: bytes, target: tuple[str, int]) -> None:
        dst = self._resolve(target[0], ep.node)
        rng = self._udp_rng
        sid = next(self._segment_ids)
        now = self.loop.time()
        if rng.random() < self.udp_loss:
            self.sim.trace.record(
                "net.drop",
                ep.node.name,
                dst=dst.name,
                seg=sid,
                size=len(data),
                reason="loss",
                sent=now,
            )
            return
        copies = 2 if rng.random() < self.udp_duplicate else 1
        src_addr = (ep.node.ip, ep.port)
        for _ in range(copies):
            when = now + self._latency(ep.node, dst)
            self.loop._call_at_internal(
                when,
                self._deliver_datagram,
                sid,
                ep.node,
                src_addr,
                dst,
                target[1],
                data,
                now,
                context=self._ctx,
            )

    def _deliver_datagram(
        self,
        sid: int,
        src: Node,
        src_addr: tuple[str, int],
        dst: Node,
        port: int,
        data: bytes,
        sent: float,
    ) -> None:
        if not self._link_open(src, dst):
            self.sim.trace.record(
                "net.drop",
                dst.name,
                src=src.name,
                seg=sid,
                size=len(data),
                reason="unreachable",
                sent=sent,
            )
            return
        target = self._udp.get((dst.name, port))
        if target is None or target.closed or not target.inc.alive:
            self.sim.trace.record(
                "net.drop",
                dst.name,
                src=src.name,
                seg=sid,
                size=len(data),
                reason="no-listener",
                sent=sent,
            )
            return
        self.segments_delivered += 1
        self.bytes_delivered += len(data)
        self.sim.trace.record(
            "net.msg",
            dst.name,
            src=src.name,
            conn=0,
            seg=sid,
            kind="DGRAM",
            size=len(data),
            sent=sent,
        )
        self.loop.call_soon(target._receive, data, src_addr, context=target.context)


def _set_exception_unless_done(fut: asyncio.Future[Any], exc: BaseException) -> None:
    if not fut.done():
        fut.set_exception(exc)
