"""Command line interface: `lunochat chat --listen 9000 [--connect HOST:PORT]`."""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys
import threading
from collections.abc import AsyncIterator

from lunochat.session import HandshakeError, NotConnected, SessionManager
from lunochat.transport.tcp import TcpTransport
from lunochat.wire.envelope import EnvelopeError
from lunochat.wire.framing import FramingError


def short(node_id: bytes) -> str:
    return node_id.hex()[:8]


async def stdin_lines() -> AsyncIterator[str]:
    """Read lines from the keyboard without blocking the event loop.

    A daemon thread does the blocking read, so quitting never waits for another Enter.
    """
    loop = asyncio.get_running_loop()
    queue: asyncio.Queue[str | None] = asyncio.Queue()

    def reader() -> None:
        try:
            for line in sys.stdin:
                loop.call_soon_threadsafe(queue.put_nowait, line.rstrip("\r\n"))
            loop.call_soon_threadsafe(queue.put_nowait, None)
        except RuntimeError:  # the loop is already closed: we are shutting down
            pass

    threading.Thread(target=reader, daemon=True).start()
    while (line := await queue.get()) is not None:
        yield line


async def run_chat(args: argparse.Namespace) -> None:
    def on_text(peer_id: bytes, text: str) -> None:
        print(f"[{short(peer_id)}] {text}", flush=True)

    def on_peer_change(peer_id: bytes, connected: bool) -> None:
        state = "connected" if connected else "disconnected"
        print(f"* peer {short(peer_id)} {state}", flush=True)

    transport = TcpTransport(args.host, args.listen)
    manager = SessionManager(transport, on_text=on_text, on_peer_change=on_peer_change)
    await manager.start()
    print(f"Your node id: {short(manager.node_id)}  (listening on {args.host}:{transport.port})")
    print("Type a message and press Enter. Commands: /peers  /quit", flush=True)

    try:
        if args.connect:
            try:
                await manager.connect(args.connect)
            except (OSError, ValueError, HandshakeError, EnvelopeError, FramingError) as e:
                print(f"Could not connect to {args.connect}: {e}", flush=True)

        async for line in stdin_lines():
            if line == "/quit":
                break
            if line == "/peers":
                print("peers:", [short(p) for p in manager.peers()] or "none", flush=True)
            elif line.strip():
                peers = manager.peers()
                if not peers:
                    print("(nobody is connected yet)", flush=True)
                    continue
                try:
                    await manager.send_text(peers[0], line)
                except (NotConnected, ConnectionError, ValueError) as e:
                    print(f"(not sent: {e})", flush=True)
    finally:
        await manager.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="lunochat", description="P2P encrypted messenger")
    parser.add_argument("-v", "--verbose", action="store_true", help="show debug logs")
    sub = parser.add_subparsers(dest="command", required=True)

    chat = sub.add_parser("chat", help="start a chat node")
    chat.add_argument("--listen", type=int, default=0, metavar="PORT", help="port (0 = random)")
    chat.add_argument("--host", default="127.0.0.1", help="address to listen on")
    chat.add_argument("--connect", metavar="HOST:PORT", help="also connect to this peer")

    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.WARNING)
    try:
        asyncio.run(run_chat(args))
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
