"""In-flight call bookkeeping and the cancellation tree."""

import asyncio
import contextlib
import contextvars
import enum

from .exc import CancelledError


class CallState(enum.Enum):
    PENDING = "pending"
    NORMAL = "normal"        # settled with a reply or application exception
    CANCELLED = "cancelled"
    FAILED = "failed"        # protocol/transport failure
    ABANDONED = "abandoned"  # peer vanished while the call was pending


# Tracks the RPCCall whose handler is currently running on this task, so
# calls issued from inside a handler are linked into the cancellation tree
# automatically.
current_call_var = contextvars.ContextVar("thriftpy2_bidi_current_call")


def current_call():
    return current_call_var.get(None)


@contextlib.contextmanager
def enter_call(call):
    """Make *call* the current cancellation context for this task."""
    token = current_call_var.set(call)
    try:
        yield call
    finally:
        current_call_var.reset(token)


class RPCCall(object):
    """One logical call, on either side of the session.

    An **outbound** call is created by :meth:`RPCSession.call`; its *future*
    is what the originator awaits.  An **inbound** call is created when a
    ``CALL`` frame arrives; its *task* runs the local handler.

    A single object may carry both roles: an inbound handler that calls the
    peer gets an outbound child call whose *parent* is the inbound one.
    Linking those children is what makes "the call and every callback it
    spawned, recursively" cancellable as one unit.
    """

    __slots__ = ("direction", "seqid", "method", "service", "future",
                 "task", "parent", "children", "state", "cancel_event",
                 "cancel_reason", "settled_result", "_depth",
                 "cancel_frame_sent", "_ack_sent")

    def __init__(self, direction, seqid, method, service, parent=None):
        self.direction = direction        # 'out' or 'in'
        self.seqid = seqid
        self.method = method
        self.service = service            # service class providing codecs
        self.future = asyncio.get_event_loop().create_future()
        self.task = None                  # inbound handler task only
        self.parent = parent
        self.children = set()
        self.state = CallState.PENDING
        self.cancel_event = asyncio.Event()
        self.cancel_reason = None
        self.settled_result = None
        self._depth = (parent._depth + 1) if parent is not None else 0
        self.cancel_frame_sent = False
        self._ack_sent = False

        if parent is not None:
            parent.children.add(self)

    # -- tree helpers -----------------------------------------------------

    def detach(self):
        if self.parent is not None:
            self.parent.children.discard(self)
            self.parent = None

    def iter_subtree(self):
        yield self
        for child in list(self.children):
            for item in child.iter_subtree():
                yield item

    def handler_tasks(self):
        return [c.task for c in self.iter_subtree()
                if c.task is not None and not c.task.done()]

    # -- cancellation -----------------------------------------------------

    def request_cancel(self, reason):
        """Signal cancellation. Idempotent; True only on the first request."""
        if self.cancel_event.is_set():
            return False
        self.state = CallState.CANCELLED
        self.cancel_reason = reason
        self.cancel_event.set()
        return True

    def is_cancel_requested(self):
        return self.cancel_event.is_set()

    def cancelled_exception(self):
        return CancelledError(
            "call %s seqid=%d cancelled: %s"
            % (self.direction, self.seqid,
               self.cancel_reason or "cancelled by owner/peer"))

    # -- settlement -------------------------------------------------------

    def settle(self, state, result):
        """Finalize exactly once.

        Late replies after cancellation or a protocol error are rejected, so
        a reply can never be delivered to the wrong (or a different) waiter.
        """
        if self.future.done():
            return False
        self.state = state
        self.settled_result = result
        if isinstance(result, BaseException):
            self.future.set_exception(result)
        else:
            self.future.set_result(result)
        self.detach()
        return True

    def __repr__(self):
        return ("RPCCall(dir=%s seqid=%d method=%s state=%s)"
                % (self.direction, self.seqid, self.method,
                   self.state.value))
