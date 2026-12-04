"""An in-memory network for tests: no sockets, no ports, no flakiness.

`MemoryNetwork` plays the role of the internet. Each `transport(name)` is a machine on it
that can listen at that name and dial other names. Optional random latency makes the
order in which things happen vary, which is how races (like two peers dialing each other
at the same moment) are shaken out.
"""

import asyncio
from collections.abc import Callable

from lunochat.transport.base import Connection, OnConnection
from lunochat.wire.framing import MAX_FRAME, ConnectionClosed, FramingError

_EOF = object()


class MemoryConnection:
    def __init__(
        self,
        inbox: asyncio.Queue,
        outbox: asyncio.Queue,
        delay: Callable[[], float] | None = None,
    ):
        self._inbox = inbox
        self._outbox = outbox
        self._delay = delay
        self._closed = False
        self._peer: MemoryConnection | None = None

    @property
    def closed(self) -> bool:
        return self._closed

    async def send(self, data: bytes) -> None:
        if len(data) > MAX_FRAME:
            raise FramingError(f"frame too large: {len(data)} > {MAX_FRAME}")
        if self._closed or (self._peer is not None and self._peer._closed):
            raise ConnectionClosed("connection closed")
        if self._delay is not None:
            await asyncio.sleep(self._delay())
            if self._closed or (self._peer is not None and self._peer._closed):
                raise ConnectionClosed("connection closed")
        self._outbox.put_nowait(bytes(data))

    async def recv(self) -> bytes:
        item = await self._inbox.get()
        if item is _EOF:
            self._inbox.put_nowait(_EOF)  # keep answering "closed" on later calls
            raise ConnectionClosed("connection closed")
        return item

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._inbox.put_nowait(_EOF)  # wakes our own pending recv()
        self._outbox.put_nowait(_EOF)  # the peer sees EOF after any queued data


def memory_pair(
    delay: Callable[[], float] | None = None,
) -> tuple[MemoryConnection, MemoryConnection]:
    q1: asyncio.Queue = asyncio.Queue()
    q2: asyncio.Queue = asyncio.Queue()
    a = MemoryConnection(q1, q2, delay)
    b = MemoryConnection(q2, q1, delay)
    a._peer, b._peer = b, a
    return a, b


class MemoryNetwork:
    def __init__(self, delay: Callable[[], float] | None = None):
        self._delay = delay
        self._listeners: dict[str, OnConnection] = {}
        self._tasks: set[asyncio.Task] = set()

    def transport(self, address: str) -> "MemoryTransport":
        return MemoryTransport(self, address)


class MemoryTransport:
    def __init__(self, network: MemoryNetwork, address: str):
        self._network = network
        self.address = address

    async def listen(self, on_connection: OnConnection) -> None:
        self._network._listeners[self.address] = on_connection

    async def dial(self, address: str) -> Connection:
        handler = self._network._listeners.get(address)
        if handler is None:
            raise ConnectionRefusedError(f"nothing is listening at {address!r}")
        ours, theirs = memory_pair(self._network._delay)
        task = asyncio.create_task(handler(theirs))
        self._network._tasks.add(task)
        task.add_done_callback(self._network._tasks.discard)
        return ours

    async def close(self) -> None:
        self._network._listeners.pop(self.address, None)
