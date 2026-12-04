"""TCP transport: frames over a real socket.

Temporary and unencrypted at this stage. Later stages put a secure handshake on top.
"""

import asyncio
import contextlib

from lunochat.transport.base import Connection, OnConnection
from lunochat.wire.framing import ConnectionClosed, read_frame, write_frame


def parse_address(address: str) -> tuple[str, int]:
    """'host:port' or '[::1]:port' -> (host, port)."""
    host, sep, port = address.rpartition(":")
    if not sep or not host or not port.isdigit() or not 0 < int(port) < 65536:
        raise ValueError(f"expected HOST:PORT, got {address!r}")
    return host.strip("[]"), int(port)


class TcpConnection:
    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        self._reader = reader
        self._writer = writer
        self._closed = False

    async def send(self, data: bytes) -> None:
        if self._closed:
            raise ConnectionClosed("connection closed")
        try:
            await write_frame(self._writer, data)
        except ConnectionClosed:
            raise
        except OSError as e:  # includes ConnectionResetError / BrokenPipeError
            raise ConnectionClosed(str(e)) from None

    async def recv(self) -> bytes:
        try:
            return await read_frame(self._reader)
        except ConnectionClosed:
            raise
        except OSError as e:  # Windows often reports a closed peer as ConnectionResetError
            raise ConnectionClosed(str(e)) from None

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._writer.close()
        with contextlib.suppress(OSError, asyncio.TimeoutError):
            await asyncio.wait_for(self._writer.wait_closed(), 2)


class TcpTransport:
    def __init__(self, host: str = "127.0.0.1", port: int = 0, connect_timeout: float = 10.0):
        self.host = host
        self.port = port  # 0 = let the OS pick; the real port is set by listen()
        self._connect_timeout = connect_timeout
        self._server: asyncio.Server | None = None

    async def listen(self, on_connection: OnConnection) -> None:
        async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            await on_connection(TcpConnection(reader, writer))

        self._server = await asyncio.start_server(handle, self.host, self.port)
        self.port = self._server.sockets[0].getsockname()[1]

    async def dial(self, address: str) -> Connection:
        host, port = parse_address(address)
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(host, port), self._connect_timeout
            )
        except asyncio.TimeoutError:
            raise ConnectionError(f"connecting to {address} timed out") from None
        return TcpConnection(reader, writer)

    async def close(self) -> None:
        if self._server is not None:
            self._server.close()
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._server.wait_closed(), 2)
