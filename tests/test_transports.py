import asyncio

import pytest

from lunochat.transport.memory import MemoryNetwork, memory_pair
from lunochat.transport.tcp import TcpTransport, parse_address
from lunochat.wire.framing import MAX_FRAME, ConnectionClosed, FramingError


def run(coro):
    return asyncio.run(coro)


# --- memory transport ------------------------------------------------------


def test_memory_pair_both_directions_in_order():
    async def go():
        a, b = memory_pair()
        await a.send(b"1")
        await a.send(b"2")
        await b.send(b"back")
        assert await b.recv() == b"1"
        assert await b.recv() == b"2"
        assert await a.recv() == b"back"

    run(go())


def test_memory_close_is_seen_by_the_peer_after_queued_data():
    async def go():
        a, b = memory_pair()
        await a.send(b"last words")
        await a.close()
        assert await b.recv() == b"last words"
        with pytest.raises(ConnectionClosed):
            await b.recv()
        with pytest.raises(ConnectionClosed):
            await b.recv()  # and it stays closed
        with pytest.raises(ConnectionClosed):
            await b.send(b"hello?")

    run(go())


def test_memory_close_wakes_our_own_pending_recv():
    async def go():
        a, _b = memory_pair()
        waiting = asyncio.create_task(a.recv())
        await asyncio.sleep(0)
        await a.close()
        with pytest.raises(ConnectionClosed):
            await waiting

    run(go())


def test_memory_enforces_the_frame_limit_like_tcp_does():
    async def go():
        a, _b = memory_pair()
        with pytest.raises(FramingError):
            await a.send(b"x" * (MAX_FRAME + 1))

    run(go())


def test_memory_network_dial_and_refused():
    async def go():
        net = MemoryNetwork()
        server, client = net.transport("server"), net.transport("client")
        got = []

        async def on_conn(conn):
            got.append(await conn.recv())

        await server.listen(on_conn)
        conn = await client.dial("server")
        await conn.send(b"hi")
        await asyncio.sleep(0.01)
        assert got == [b"hi"]
        with pytest.raises(ConnectionRefusedError):
            await client.dial("nowhere")

    run(go())


# --- tcp transport ---------------------------------------------------------


def test_parse_address():
    assert parse_address("127.0.0.1:9000") == ("127.0.0.1", 9000)
    assert parse_address("example.org:80") == ("example.org", 80)
    assert parse_address("[::1]:9000") == ("::1", 9000)


@pytest.mark.parametrize("bad", ["", "localhost", ":9000", "host:", "host:abc", "host:0", "h:70000"])
def test_parse_address_rejects_garbage(bad):
    with pytest.raises(ValueError):
        parse_address(bad)


def test_tcp_roundtrip_and_close():
    async def go():
        server = TcpTransport()
        received = []
        done = asyncio.Event()

        async def on_conn(conn):
            received.append(await conn.recv())
            await conn.send(b"pong")
            with pytest.raises(ConnectionClosed):
                await conn.recv()  # the client closes next
            done.set()

        await server.listen(on_conn)
        assert server.port != 0

        client = TcpTransport()
        conn = await client.dial(f"127.0.0.1:{server.port}")
        await conn.send(b"ping")
        assert await conn.recv() == b"pong"
        await conn.close()
        await asyncio.wait_for(done.wait(), 2)
        assert received == [b"ping"]
        await server.close()

    run(go())


def test_tcp_dial_refused():
    async def go():
        server = TcpTransport()
        await server.listen(lambda c: asyncio.sleep(0))
        port = server.port
        await server.close()
        with pytest.raises(OSError):
            await TcpTransport().dial(f"127.0.0.1:{port}")

    run(go())
