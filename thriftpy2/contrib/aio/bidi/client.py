"""Client side of a bidirectional RPC session."""

import asyncio
import functools
import socket

from .session import RPCSession, bind_session, resolve_service


class BidiClient(object):
    """Proxy exposing the *peer service's* methods as async coroutines.

    ``client.<method>(...)`` invokes the peer on the shared session. The
    object also exposes the underlying :class:`RPCSession` as ``.session``
    so handlers running locally can issue calls and revocations through it.
    """

    def __init__(self, session, peer_service):
        self._session = session
        self._service = resolve_service(peer_service)

    @property
    def session(self):
        return self._session

    def __getattr__(self, name):
        if name.startswith("_"):
            raise AttributeError(name)
        if name in self._service.thrift_services:
            return functools.partial(self._invoke, name)
        raise AttributeError(
            "%s has no method %r" % (self.__class__.__name__, name))

    def __dir__(self):
        return list(self._service.thrift_services)

    async def _invoke(self, method, *args, **kwargs):
        return await self._session.call(method, *args, **kwargs)

    async def close(self):
        await self._session.aclose()


async def connect_bidi(local_service, peer_service, handler, host="localhost",
                       port=9090, *, unix_socket=None, ssl_context=None,
                       server_hostname=None, max_frame_size=None,
                       protocol_error_cb=None, fatal_error_cb=None,
                       on_close=None, name="bidi-client",
                       socket_family=socket.AF_INET,
                       connect_timeout=None):
    """Open a TCP connection and return a running :class:`BidiClient`.

    * *local_service*: Thrift module describing the services this side
      implements (used to decode/encode inbound calls);
    * *peer_service*: Thrift module describing the peer's services (used to
      build outbound calls);
    * *handler*: object with async methods matching *local_service*.
    """
    kwargs = {}
    if unix_socket is not None:
        open_coro = asyncio.open_unix_connection(path=unix_socket, **kwargs)
    else:
        kwargs["family"] = socket_family
        if ssl_context is not None:
            kwargs["ssl"] = ssl_context
            kwargs["server_hostname"] = server_hostname or host
        open_coro = asyncio.open_connection(host, port, **kwargs)

    if connect_timeout is not None:
        reader, writer = await asyncio.wait_for(open_coro, connect_timeout)
    else:
        reader, writer = await open_coro

    session = RPCSession(
        reader, writer, local_service, peer_service, handler,
        max_frame_size=max_frame_size or _default_frame_size(),
        protocol_error_cb=protocol_error_cb,
        fatal_error_cb=fatal_error_cb, on_close=on_close, name=name)
    bind_session(handler, session)
    session.start()
    return BidiClient(session, peer_service)


def _default_frame_size():
    from .session import DEFAULT_MAX_FRAME_SIZE
    return DEFAULT_MAX_FRAME_SIZE
