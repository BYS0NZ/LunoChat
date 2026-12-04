"""The two small interfaces the rest of LunoChat talks to.

Everything above this layer (sessions, messaging) only knows about `Connection` and
`Transport`. Whether the bytes travel over TCP, an in-memory queue (tests) or, later,
QUIC does not matter to it.
"""

from collections.abc import Awaitable, Callable
from typing import Protocol

OnConnection = Callable[["Connection"], Awaitable[None]]


class Connection(Protocol):
    """A bidirectional stream of whole messages (frames)."""

    async def send(self, data: bytes) -> None:
        """Send one message. Raises ConnectionClosed if the connection is gone."""

    async def recv(self) -> bytes:
        """Wait for one message. Raises ConnectionClosed when the peer goes away."""

    async def close(self) -> None:
        """Close the connection. Safe to call more than once."""


class Transport(Protocol):
    async def listen(self, on_connection: OnConnection) -> None:
        """Start accepting connections; call `on_connection` for each new one."""

    async def dial(self, address: str) -> Connection:
        """Open a connection to `address`."""

    async def close(self) -> None:
        """Stop listening."""
