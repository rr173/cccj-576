"""Exceptions used by the bidirectional async RPC session."""


class SessionError(Exception):
    """Base class for session level errors."""


class SessionClosedError(SessionError):
    """Raised when an operation is attempted on a closed session."""


class CancelledError(SessionError):
    """Raised inside a call chain when the call was revoked.

    Handlers should treat this as cooperative cancellation: finish any
    asynchronous cleanup and return/raise promptly.  It is never delivered
    to the peer as an application exception; the originator receives it from
    :meth:`RPCSession.cancel` instead.
    """


class UnownedMessageError(SessionError):
    """A reply/exception frame could not be matched to a pending call.

    This happens when a reply arrives after the call was already settled
    (for instance because it was cancelled), or when no call with the given
    direction/seqid exists.  The frame is dropped rather than delivered to
    an unrelated waiter.
    """
