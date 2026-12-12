"""Bidirectional, multiplexed async Thrift RPC sessions.

This package adds full-duplex RPC on top of a single TCP connection:

* both endpoints may issue ``CALL`` messages and process incoming ``CALL``
  messages concurrently on the same connection;
* sequence numbers are namespaced per direction, so both sides may reuse
  the same seqid at the same time;
* replies may complete in any order;
* handlers may call back into the peer, and those callbacks may issue
  further nested calls;
* in-flight calls form cancellation trees and can be revoked with
  :meth:`RPCSession.cancel`;
* malformed frames are reported as protocol errors without tearing the
  whole session down.

The wire format stays standard Thrift: one framed Binary message per frame,
carrying ``CALL``, ``REPLY`` or ``EXCEPTION`` message types.
"""

from .exc import (
    CancelledError,
    SessionClosedError,
    UnownedMessageError,
)
from .session import RPCSession
from .server import BidiServer, make_bidi_server
from .client import BidiClient, connect_bidi

__all__ = [
    "RPCSession",
    "BidiClient",
    "BidiServer",
    "CancelledError",
    "SessionClosedError",
    "UnownedMessageError",
    "make_bidi_server",
    "connect_bidi",
]
