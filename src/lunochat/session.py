"""The session manager: who are we talking to, and over which connection?

Rules implemented here (spec 11.6 and 12):

* Every new connection starts with a `session.hello` exchange that tells each side the
  other's node id. (Temporary: unauthenticated and unencrypted until the Noise stage.)
* One session per peer. If both peers dial each other at the same moment, we end up
  with two connections. Both sides keep the one **initiated by the peer with the lower
  node id** and close the other, so they always agree.
* Unknown message types are ignored, unless marked critical (then we answer with an
  `unsupported_type` error). Too many malformed messages close the session.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Literal

from lunochat.transport.base import Connection, Transport
from lunochat.wire.envelope import Envelope, EnvelopeError, ErrorCode, decode, encode, handling
from lunochat.wire.framing import FramingError

log = logging.getLogger(__name__)

HELLO = "session.hello"
CLOSE = "session.close"
TEXT = "msg.text"
ERROR = "error"
KNOWN_TYPES = {HELLO, CLOSE, TEXT, ERROR}

SOFTWARE = "lunochat/0.1"
MAX_TEXT_BYTES = 16 * 1024
MAX_STRIKES = 3  # malformed messages tolerated per minute
STRIKE_WINDOW = 60.0


class HandshakeError(Exception):
    """The other side did not complete the hello exchange properly."""


class NotConnected(Exception):
    """There is no live session with that peer."""


@dataclass(eq=False)
class Session:
    peer_id: bytes
    initiator_id: bytes  # node id of whoever dialed this connection
    conn: Connection
    seq: int = 0
    strikes: list[float] = field(default_factory=list)
    send_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    task: asyncio.Task | None = None


def prefer(existing_initiator: bytes, new_initiator: bytes) -> Literal["existing", "new"]:
    """Which of two connections to the same peer survives?

    The one initiated by the lower node id. If both were initiated by the same side
    (a reconnect), the newer one wins, because the older one may be a dead connection
    that nobody has noticed yet.
    """
    return "existing" if existing_initiator < new_initiator else "new"


class SessionManager:
    def __init__(
        self,
        transport: Transport,
        node_id: bytes | None = None,
        *,
        on_text: Callable[[bytes, str], None] | None = None,
        on_peer_change: Callable[[bytes, bool], None] | None = None,
        handshake_timeout: float = 10.0,
    ):
        self._transport = transport
        self.node_id = node_id if node_id is not None else os.urandom(32)
        self._on_text = on_text
        self._on_peer_change = on_peer_change
        self._handshake_timeout = handshake_timeout
        self._sessions: dict[bytes, Session] = {}
        self._tasks: set[asyncio.Task] = set()

    # ------------------------------------------------------------ public API

    async def start(self) -> None:
        await self._transport.listen(self._on_incoming)

    async def connect(self, address: str) -> bytes:
        """Dial a peer and return its node id.

        If we lose the tie-break against a simultaneous connection from the peer, we
        still return normally: we are connected, just over the other connection.
        """
        conn = await self._transport.dial(address)
        try:
            return await self._establish(conn, we_dialed=True)
        except BaseException:
            await conn.close()
            raise

    def peers(self) -> list[bytes]:
        return list(self._sessions)

    def session_with(self, peer_id: bytes) -> Session | None:
        return self._sessions.get(peer_id)

    async def send_text(self, peer_id: bytes, text: str) -> None:
        session = self._sessions.get(peer_id)
        if session is None:
            raise NotConnected(peer_id.hex())
        if len(text.encode("utf-8")) > MAX_TEXT_BYTES:
            raise ValueError(f"message longer than {MAX_TEXT_BYTES} bytes")
        session.seq += 1
        env = Envelope(type=TEXT, body={"text": text}, seq=session.seq)
        await self._send(session, env)

    async def close(self) -> None:
        for session in list(self._sessions.values()):
            with contextlib.suppress(ConnectionError, FramingError):
                await self._send(session, Envelope(type=CLOSE, body={"reason": 0}))
            await session.conn.close()
        for task in list(self._tasks):
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        await self._transport.close()

    # ------------------------------------------------------------ connections

    async def _on_incoming(self, conn: Connection) -> None:
        try:
            await self._establish(conn, we_dialed=False)
        except (HandshakeError, EnvelopeError, FramingError, ConnectionError, TimeoutError) as e:
            log.debug("rejected incoming connection: %s", e)
            await conn.close()

    async def _establish(self, conn: Connection, *, we_dialed: bool) -> bytes:
        hello = Envelope(type=HELLO, body={"node_id": self.node_id, "software": SOFTWARE})
        await conn.send(encode(hello))
        peer_id = await self._read_hello(conn)
        if peer_id == self.node_id:
            raise HandshakeError("that is ourselves")
        initiator_id = self.node_id if we_dialed else peer_id
        await self._adopt(conn, peer_id, initiator_id)
        return peer_id

    async def _read_hello(self, conn: Connection) -> bytes:
        try:
            data = await asyncio.wait_for(conn.recv(), self._handshake_timeout)
        except TimeoutError:
            raise HandshakeError("no hello in time") from None
        env = decode(data)
        node_id = env.body.get("node_id")
        if env.type != HELLO or not isinstance(node_id, bytes) or len(node_id) != 32:
            raise HandshakeError("first message was not a valid hello")
        return node_id

    async def _adopt(self, conn: Connection, peer_id: bytes, initiator_id: bytes) -> None:
        existing = self._sessions.get(peer_id)
        if existing is not None and prefer(existing.initiator_id, initiator_id) == "existing":
            log.debug("duplicate connection to %s: keeping the existing one", peer_id.hex()[:8])
            await conn.close()
            return

        session = Session(peer_id=peer_id, initiator_id=initiator_id, conn=conn)
        self._sessions[peer_id] = session  # replace first, so the old session's cleanup
        if existing is not None:  # sees it is no longer the current one
            await existing.conn.close()
        session.task = self._spawn(self._run(session))
        if existing is None and self._on_peer_change:
            self._on_peer_change(peer_id, True)

    def _spawn(self, coro) -> asyncio.Task:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    # ------------------------------------------------------------ one session

    async def _send(self, session: Session, env: Envelope) -> None:
        async with session.send_lock:
            await session.conn.send(encode(env))

    async def _run(self, session: Session) -> None:
        try:
            while True:
                data = await session.conn.recv()
                try:
                    env = decode(data)
                except EnvelopeError as e:
                    log.debug("malformed message from %s: %s", session.peer_id.hex()[:8], e)
                    if self._strike(session):
                        break
                    continue
                if not await self._dispatch(session, env):
                    break
        except (ConnectionError, FramingError) as e:
            log.debug("session with %s ended: %s", session.peer_id.hex()[:8], e)
        finally:
            await session.conn.close()
            if self._sessions.get(session.peer_id) is session:  # not replaced meanwhile
                del self._sessions[session.peer_id]
                if self._on_peer_change:
                    self._on_peer_change(session.peer_id, False)

    async def _dispatch(self, session: Session, env: Envelope) -> bool:
        """Handle one envelope. Returns False if the session should end."""
        kind = handling(env, KNOWN_TYPES)
        if kind == "ignore":
            return True
        if kind == "unsupported":
            err = Envelope(
                type=ERROR,
                body={"code": int(ErrorCode.UNSUPPORTED_TYPE), "reason": "unsupported_type"},
                reply_to=env.msg_id,
            )
            await self._send(session, err)
            return True
        if env.type == CLOSE:
            return False
        if env.type == TEXT:
            text = env.body.get("text")
            if not isinstance(text, str) or len(text.encode("utf-8")) > MAX_TEXT_BYTES:
                return not self._strike(session)
            if self._on_text:
                self._on_text(session.peer_id, text)
        return True  # a repeated hello or an error message: nothing to do yet

    @staticmethod
    def _strike(session: Session) -> bool:
        """Record a malformed message. True means: too many, close the session."""
        now = time.monotonic()
        session.strikes = [t for t in session.strikes if now - t < STRIKE_WINDOW] + [now]
        return len(session.strikes) >= MAX_STRIKES
