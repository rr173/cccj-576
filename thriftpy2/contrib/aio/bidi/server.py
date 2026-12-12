"""Server side of bidirectional RPC sessions.

One :class:`BidiServer` accepts many TCP connections. Every connection gets
its own :class:`RPCSession`; a protocol/transport failure on one connection
only ends that session and never stops the listening socket, so new
connections keep being accepted.
"""

import asyncio
import logging
import socket

from .session import DEFAULT_MAX_FRAME_SIZE, RPCSession, bind_session

logger = logging.getLogger(__name__)


class BidiServer(object):
    def __init__(self, local_service, peer_service, handler_factory,
                 host="localhost", port=9090, *, unix_socket=None,
                 ssl_context=None, max_frame_size=DEFAULT_MAX_FRAME_SIZE,
                 protocol_error_cb=None, fatal_error_cb=None,
                 name="bidi-server", socket_family=socket.AF_INET,
                 backlog=128):
        self._local_service = local_service
        self._peer_service = peer_service
        # Either a zero-argument callable returning a fresh handler per
        # connection, or a handler object shared by every connection.
        self._handler_factory = handler_factory
        self._host = host
        self._port = port
        self._unix_socket = unix_socket
        self._ssl_context = ssl_context
        self._max_frame_size = max_frame_size
        self._protocol_error_cb = protocol_error_cb
        self._fatal_error_cb = fatal_error_cb
        self._name = name
        self._socket_family = socket_family
        self._backlog = backlog

        self._server = None
        self._sessions = set()

    @property
    def sessions(self):
        return set(self._sessions)

    async def start(self):
        if self._server is not None:
            return self._server
        if self._unix_socket is not None:
            self._server = await asyncio.start_unix_server(
                self._on_connection, path=self._unix_socket,
                ssl=self._ssl_context, backlog=self._backlog)
        else:
            self._server = await asyncio.start_server(
                self._on_connection, self._host, self._port,
                family=self._socket_family, ssl=self._ssl_context,
                backlog=self._backlog)
        return self._server

    # Backwards-friendly alias.
    async def serve(self):
        await self.start()

    async def _on_connection(self, reader, writer):
        peer = writer.get_extra_info("peername")
        name = "%s-conn-%s" % (self._name, peer)
        handler = self._make_handler()
        session = RPCSession(
            reader, writer, self._local_service, self._peer_service,
            handler, max_frame_size=self._max_frame_size,
            protocol_error_cb=self._protocol_error_cb,
            fatal_error_cb=self._fatal_error_cb,
            on_close=self._on_session_close, name=name)
        bind_session(handler, session)
        self._sessions.add(session)
        session.start()
        # Keep the session alive until its reader task exits. Exceptions are
        # already handled inside the session.
        await session.wait_closed()

    def _make_handler(self):
        factory = self._handler_factory
        if factory is None:
            raise ValueError("handler_factory is required")
        if callable(factory):
            try:
                return factory()
            except TypeError:
                # Treat a plain handler object as "factory".
                return factory
        return factory

    def _on_session_close(self, session):
        self._sessions.discard(session)
    async def aclose(self):
        for session in list(self._sessions):
            await session.aclose()
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None

    def close(self):
        """Schedule graceful close; usable outside a coroutine."""
        loop = asyncio.get_event_loop()
        return loop.create_task(self.aclose())


def make_bidi_server(local_service, peer_service, handler_factory,
                     host="localhost", port=9090, **kwargs):
    """Construct (not yet started) :class:`BidiServer`.

    Await ``server.start()`` (or ``server.serve()``) afterwards.
    """
    return BidiServer(local_service, peer_service, handler_factory,
                      host=host, port=port, **kwargs)
