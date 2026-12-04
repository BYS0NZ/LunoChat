import asyncio
import os
import random

import pytest

from lunochat.session import (
    HELLO,
    HandshakeError,
    NotConnected,
    SessionManager,
    prefer,
)
from lunochat.transport.memory import MemoryNetwork
from lunochat.wire.envelope import Envelope, ErrorCode, decode, encode
from lunochat.wire.framing import ConnectionClosed


def run(coro):
    return asyncio.run(coro)


async def wait_until(condition, timeout=2.0):
    async def poll():
        while not condition():
            await asyncio.sleep(0.001)

    await asyncio.wait_for(poll(), timeout)


class Node:
    """A SessionManager plus a record of what happened to it."""

    def __init__(self, net, name, node_id=None, **kw):
        self.name = name
        self.texts: list[tuple[bytes, str]] = []
        self.events: list[tuple[bytes, bool]] = []
        self.manager = SessionManager(
            net.transport(name),
            node_id,
            on_text=lambda p, t: self.texts.append((p, t)),
            on_peer_change=lambda p, c: self.events.append((p, c)),
            **kw,
        )

    async def start(self):
        await self.manager.start()
        return self

    @property
    def id(self):
        return self.manager.node_id


async def pair(net=None, **kw):
    net = net or MemoryNetwork()
    a = await Node(net, "a", **kw).start()
    b = await Node(net, "b", **kw).start()
    return net, a, b


# --- the tie-break rule ----------------------------------------------------


def test_prefer_keeps_the_connection_started_by_the_lower_id():
    low, high = b"\x01" * 32, b"\x02" * 32
    assert prefer(existing_initiator=low, new_initiator=high) == "existing"
    assert prefer(existing_initiator=high, new_initiator=low) == "new"
    assert prefer(existing_initiator=low, new_initiator=low) == "new"  # reconnect: newer wins


# --- normal chat -----------------------------------------------------------


def test_two_nodes_exchange_text():
    async def go():
        _, a, b = await pair()
        peer = await a.manager.connect("b")
        assert peer == b.id
        await wait_until(lambda: a.id in b.manager.peers())

        await a.manager.send_text(b.id, "hello b")
        await b.manager.send_text(a.id, "hello a")
        await wait_until(lambda: a.texts and b.texts)
        assert b.texts == [(a.id, "hello b")]
        assert a.texts == [(b.id, "hello a")]
        assert a.events == [(b.id, True)]
        assert b.events == [(a.id, True)]

    run(go())


def test_messages_keep_their_order():
    async def go():
        _, a, b = await pair()
        await a.manager.connect("b")
        for i in range(50):
            await a.manager.send_text(b.id, str(i))
        await wait_until(lambda: len(b.texts) == 50)
        assert [t for _, t in b.texts] == [str(i) for i in range(50)]

    run(go())


def test_send_to_unknown_peer_and_oversized_text():
    async def go():
        _, a, b = await pair()
        with pytest.raises(NotConnected):
            await a.manager.send_text(b.id, "anyone?")
        await a.manager.connect("b")
        with pytest.raises(ValueError):
            await a.manager.send_text(b.id, "x" * (16 * 1024 + 1))

    run(go())


def test_disconnect_is_reported_and_reconnect_works():
    async def go():
        _, a, b = await pair()
        await a.manager.connect("b")
        await wait_until(lambda: a.id in b.manager.peers())
        await b.manager.close()
        await wait_until(lambda: a.events == [(b.id, True), (b.id, False)])
        assert a.manager.peers() == []

        b2 = await Node(a.manager._transport._network, "b", node_id=b.id).start()
        await a.manager.connect("b")
        await a.manager.send_text(b.id, "welcome back")
        await wait_until(lambda: b2.texts)
        assert b2.texts == [(a.id, "welcome back")]

    run(go())


def test_connecting_to_ourselves_is_refused():
    async def go():
        net = MemoryNetwork()
        me = await Node(net, "me").start()
        with pytest.raises(HandshakeError):
            await me.manager.connect("me")
        assert me.manager.peers() == []

    run(go())


# --- the simultaneous-connect race (problem P2 in the spec) ------------------


def test_simultaneous_dial_converges_on_one_connection():
    """Both peers dial each other at the same moment, with random network delays.

    Whatever the timing, both must end up with exactly one session, over the connection
    initiated by the peer with the lower id, and messages must flow over it.
    """

    async def one_round(seed: int):
        rng = random.Random(seed)
        net = MemoryNetwork(delay=lambda: rng.random() * 0.003)
        a = await Node(net, "a", os.urandom(32)).start()
        b = await Node(net, "b", os.urandom(32)).start()
        lower = min(a.id, b.id)

        async def dial(node, address):
            await asyncio.sleep(rng.random() * 0.003)
            await node.manager.connect(address)

        await asyncio.gather(dial(a, "b"), dial(b, "a"))

        def settled():
            sa, sb = a.manager.session_with(b.id), b.manager.session_with(a.id)
            return sa and sb and sa.initiator_id == lower and sb.initiator_id == lower

        await wait_until(settled)
        await asyncio.sleep(0.02)  # nothing may change afterwards
        assert settled()
        assert a.manager.peers() == [b.id]
        assert b.manager.peers() == [a.id]

        await a.manager.send_text(b.id, "from a")
        await b.manager.send_text(a.id, "from b")
        await wait_until(lambda: a.texts and b.texts)
        assert a.texts == [(b.id, "from b")]
        assert b.texts == [(a.id, "from a")]
        await a.manager.close()
        await b.manager.close()

    async def go():
        for seed in range(150):
            await one_round(seed)

    run(go())


def test_dialing_twice_keeps_one_session_and_it_still_works():
    async def go():
        _, a, b = await pair()
        await a.manager.connect("b")
        await a.manager.connect("b")  # e.g. a reconnect while the old connection looks alive
        await wait_until(lambda: len(b.manager.peers()) == 1)
        await asyncio.sleep(0.02)  # let the replaced connection finish closing
        assert a.manager.peers() == [b.id] and b.manager.peers() == [a.id]
        await a.manager.send_text(b.id, "still here")
        await wait_until(lambda: b.texts)
        # the replaced session must not have reported a disconnect
        assert a.events == [(b.id, True)]

    run(go())


# --- hostile or confused peers ---------------------------------------------


async def fake_peer(net, target="b", *, hello=True, node_id=None):
    """A raw connection into a node, so tests can send exactly what they like."""
    conn = await net.transport("fake").dial(target)
    if hello:
        node_id = node_id or os.urandom(32)
        await conn.send(encode(Envelope(type=HELLO, body={"node_id": node_id})))
        assert decode(await conn.recv()).type == HELLO
    return conn


def test_first_message_must_be_a_hello():
    async def go():
        net, _a, b = await pair()
        conn = await fake_peer(net, hello=False)
        await conn.send(encode(Envelope(type="msg.text", body={"text": "no hello"})))
        await conn.recv()  # b's own hello
        with pytest.raises(ConnectionClosed):
            await conn.recv()
        assert b.manager.peers() == []

    run(go())


def test_silent_peer_times_out_during_handshake():
    async def go():
        net = MemoryNetwork()
        b = await Node(net, "b", handshake_timeout=0.05).start()
        conn = await net.transport("fake").dial("b")
        await conn.recv()  # b's hello; we never answer
        with pytest.raises(ConnectionClosed):
            await asyncio.wait_for(conn.recv(), 1)
        assert b.manager.peers() == []

    run(go())


def test_garbage_in_the_handshake_is_rejected():
    async def go():
        net, _a, b = await pair()
        conn = await fake_peer(net, hello=False)
        await conn.send(b"\xff\xfe not cbor at all")
        await conn.recv()
        with pytest.raises(ConnectionClosed):
            await conn.recv()
        assert b.manager.peers() == []

    run(go())


def test_unknown_noncritical_type_is_ignored_critical_gets_an_error():
    async def go():
        net, _a, b = await pair()
        conn = await fake_peer(net)

        await conn.send(encode(Envelope(type="msg.sticker", body={"id": 1})))  # ignored silently
        critical = Envelope(type="msg.hologram", critical=True)
        await conn.send(encode(critical))

        reply = decode(await asyncio.wait_for(conn.recv(), 1))  # the first reply is the error
        assert reply.type == "error"
        assert reply.body["code"] == int(ErrorCode.UNSUPPORTED_TYPE)
        assert reply.reply_to == critical.msg_id

        await conn.send(encode(Envelope(type="msg.text", body={"text": "still works"})))
        await wait_until(lambda: b.texts)
        assert b.texts[0][1] == "still works"

    run(go())


def test_three_malformed_messages_close_the_session():
    async def go():
        net, _a, b = await pair()
        conn = await fake_peer(net)
        await wait_until(lambda: b.manager.peers())
        for _ in range(3):
            await conn.send(b"garbage")
        with pytest.raises(ConnectionClosed):
            await asyncio.wait_for(conn.recv(), 1)
        await wait_until(lambda: not b.manager.peers())

    run(go())


def test_bad_text_bodies_count_as_malformed():
    async def go():
        net, _a, b = await pair()
        conn = await fake_peer(net)
        for body in ({"text": 5}, {}, {"text": "x" * (16 * 1024 + 1)}):
            await conn.send(encode(Envelope(type="msg.text", body=body)))
        with pytest.raises(ConnectionClosed):
            await asyncio.wait_for(conn.recv(), 1)
        assert b.texts == []

    run(go())


def test_graceful_close_message():
    async def go():
        _, a, b = await pair()
        await a.manager.connect("b")
        await wait_until(lambda: b.manager.peers())
        await a.manager.close()
        await wait_until(lambda: not b.manager.peers())

    run(go())
