"""Full-duplex, multiplexed async Thrift RPC sessions."""

import asyncio
import contextlib
import logging
import struct

from thriftpy2.protocol.exc import TProtocolException
from thriftpy2.thrift import (
    TApplicationException,
    TMessageType,
    args_to_kwargs,
)
from thriftpy2.transport import TTransportException

from .calls import CallState, RPCCall, enter_call
from .control import (
    CONTROL_CANCEL,
    CONTROL_CANCEL_ACK,
    CONTROL_METHOD,
    get_control_module,
)
from .exc import SessionClosedError, UnownedMessageError
from .frame import (
    decode_frame,
    encode_message,
    is_valid_message_type,
    read_body_struct,
    read_field_begin,
    skip,
)

logger = logging.getLogger(__name__)

# Direction markers. Each side keeps an independent sequence id space, so
# both peers may legitimately use seqid 1 at the same time.
OUT = "out"
IN = "in"

# Ceiling for a single frame; protects the reader from a huge allocation
# when a length prefix is corrupted but still positive.
DEFAULT_MAX_FRAME_SIZE = 64 * 1024 * 1024


class FrameError(Exception):
    """Framing level failure after which the byte stream cannot recover."""


def resolve_service(service):
    """Accept either a parsed thrift module or a service class.

    Existing thriftpy2 APIs (``make_aio_client``/``make_aio_server``) take
    the generated service *class*. Parsed modules expose the same class as
    an attribute. Normalize to the class here so both styles work.
    """
    if hasattr(service, "thrift_services"):
        return service
    # A module with exactly one service is unambiguous; otherwise the caller
    # must pass the service class explicitly.
    services = [getattr(service, name)
                for name in dir(service)
                if hasattr(getattr(service, name), "thrift_services")]
    if len(services) == 1:
        return services[0]
    if not services:
        raise TypeError(
            "%r is neither a thrift service class nor a module containing "
            "one" % (service,))
    raise TypeError(
        "module %r defines multiple services %s; pass the service class "
        "explicitly" % (service, [s.__name__ for s in services]))


def _raise(exc):
    raise exc


class RPCSession(object):
    """A bidirectional RPC session over one (reader, writer) transport pair.

    The same class is used on both endpoints. It concurrently:

    * runs a reader task that demultiplexes incoming frames into handler
      tasks (inbound calls), reply waiters (outbound calls) and control
      frames;
    * serializes every write so concurrent calls never interleave bytes;
    * maintains the cancellation trees spanning both directions.
    """

    def __init__(self, reader, writer, local_service, peer_service,
                 handler, *, loop=None,
                 max_frame_size=DEFAULT_MAX_FRAME_SIZE,
                 protocol_error_cb=None, fatal_error_cb=None,
                 on_close=None, name="bidi-session"):
        self._reader = reader          # asyncio.StreamReader-like
        self._writer = writer          # asyncio.StreamWriter-like
        self._local_service = resolve_service(local_service)
        self._peer_service = resolve_service(peer_service)
        self._handler = handler
        self._loop = loop or asyncio.get_event_loop()
        self._max_frame_size = max_frame_size
        self._protocol_error_cb = protocol_error_cb
        self._fatal_error_cb = fatal_error_cb
        self._on_close = on_close
        self.name = name

        self._control = get_control_module()

        # seqid -> RPCCall, namespaced per direction.
        self._pending_out = {}
        self._pending_in = {}
        # outbound seqid -> Event, set when the matching CANCEL_ACK arrives.
        self._cancel_waits = {}
        self._seq_out = 0
        self._seq_ctrl = 0

        self._write_lock = asyncio.Lock()
        self._reader_task = None
        self._closed = False
        self._close_event = asyncio.Event()
        self._close_reason = None
        self._handler_tasks = set()
        self._background = set()
        # Standalone tasks created via create_task(session.call(...)) inside
        # handlers. Tracked only so their exceptions get retrieved on
        # shutdown; the session's own call tree owns cancellation.
        self._orphan_tasks = set()

    # ------------------------------------------------------------------ #
    # Lifecycle
    # ------------------------------------------------------------------ #

    def start(self):
        if self._reader_task is None:
            self._reader_task = self._loop.create_task(self._run_reader())
        return self

    @property
    def closed(self):
        return self._closed

    @property
    def close_event(self):
        return self._close_event

    async def wait_closed(self):
        await self._close_event.wait()

    def _spawn(self, coro):
        task = self._loop.create_task(coro)
        self._background.add(task)
        task.add_done_callback(self._background.discard)
        # Background work (e.g. a late revocation ack) can fail if the
        # connection drops meanwhile; consume that outcome instead of letting
        # the event loop log an unretrieved exception.
        task.add_done_callback(self._retrieve_task_result)
        return task

    def _report_protocol_error(self, where, exc, context=None):
        logger.warning("%s: protocol error in %s: %s", self.name, where, exc)
        if self._protocol_error_cb is not None:
            try:
                res = self._protocol_error_cb(where, exc, context)
                if asyncio.iscoroutine(res):
                    self._spawn(res)
            except Exception:  # pragma: no cover - defensive
                logger.exception("protocol_error_cb raised")

    def _report_fatal(self, exc):
        logger.error("%s: session terminated: %s", self.name, exc)
        if self._fatal_error_cb is not None:
            try:
                self._fatal_error_cb(exc)
            except Exception:  # pragma: no cover - defensive
                logger.exception("fatal_error_cb raised")

    async def _run_reader(self):
        try:
            while not self._closed:
                await self._read_and_dispatch_one()
        except FrameError as exc:
            # The byte stream cannot be resynchronized; end the session.
            self._close_reason = exc
        except (TTransportException, ConnectionError, EOFError,
                asyncio.IncompleteReadError) as exc:
            self._close_reason = exc
        except Exception as exc:  # pragma: no cover - defensive
            logger.exception("%s: unexpected reader failure", self.name)
            self._close_reason = exc
        finally:
            await self._shutdown()

    async def _read_and_dispatch_one(self):
        try:
            header = await self._reader.readexactly(4)
        except asyncio.IncompleteReadError as e:
            if e.partial:
                raise FrameError(
                    "connection closed in the middle of a frame header "
                    "(%d of 4 bytes)" % len(e.partial))
            raise
        (frame_len,) = struct.unpack("!i", header)
        if frame_len <= 0:
            raise FrameError(
                "invalid outer frame length %d (must be positive)"
                % frame_len)
        if frame_len > self._max_frame_size:
            raise FrameError(
                "frame length %d exceeds limit %d"
                % (frame_len, self._max_frame_size))
        try:
            payload = await self._reader.readexactly(frame_len)
        except asyncio.IncompleteReadError as e:
            raise FrameError(
                "connection closed in the middle of a frame body "
                "(%d of %d bytes)" % (len(e.partial), frame_len))

        # Outer framing was intact, so a decode failure only kills this
        # frame; the next frame remains reachable.
        try:
            name, msg_type, seqid, reader = decode_frame(payload)
            if not is_valid_message_type(msg_type):
                raise TProtocolException(
                    TProtocolException.INVALID_DATA,
                    "unknown message type %d" % msg_type)
        except TProtocolException as exc:
            self._report_protocol_error("frame header", exc,
                                        context={"frame_len": frame_len})
            return

        if name == CONTROL_METHOD:
            await self._dispatch_control(reader)
            return

        if msg_type == TMessageType.CALL:
            await self._dispatch_call(name, seqid, reader)
        elif msg_type in (TMessageType.REPLY, TMessageType.EXCEPTION):
            self._dispatch_reply(name, msg_type, seqid, reader)
        else:
            # A oneway server method arriving at a session endpoint is not
            # part of the full-duplex contract; report and skip the frame.
            self._report_protocol_error(
                "message",
                TProtocolException(
                    TProtocolException.INVALID_DATA,
                    "unsupported message type %d for method %r"
                    % (msg_type, name)),
                context={"method": name, "seqid": seqid})

    # ------------------------------------------------------------------ #
    # Writing
    # ------------------------------------------------------------------ #

    async def _write_frame(self, frame):
        if self._closed:
            raise SessionClosedError("session %s is closed" % self.name)
        async with self._write_lock:
            self._writer.write(frame)
            await self._writer.drain()

    async def _send_message(self, name, msg_type, seqid, payload_obj):
        await self._write_frame(
            encode_message(name, msg_type, seqid, payload_obj))

    # ------------------------------------------------------------------ #
    # Outbound calls
    # ------------------------------------------------------------------ #

    async def begin_call(self, method, *args, **kwargs):
        """Start an outbound call and return its :class:`RPCCall` handle.

        The caller normally awaits ``call.future``; keep the handle to pass
        to :meth:`cancel`.
        """
        if self._closed:
            raise SessionClosedError("session %s is closed" % self.name)
        if method not in self._peer_service.thrift_services:
            raise TApplicationException(
                TApplicationException.UNKNOWN_METHOD,
                "unknown method %r on service %s"
                % (method, getattr(self._peer_service, "__name__", "?")))

        parent = _current_outbound_parent()
        self._seq_out += 1
        seqid = self._seq_out
        call = RPCCall(OUT, seqid, method, self._peer_service, parent=parent)

        args_cls = getattr(self._peer_service, method + "_args")
        try:
            kw = args_to_kwargs(args_cls.thrift_spec, *args, **kwargs)
            args_obj = args_cls()
            for key, value in kw.items():
                setattr(args_obj, key, value)
        except ValueError as e:
            call.detach()
            raise TApplicationException(
                TApplicationException.UNKNOWN_METHOD,
                "missing required argument %s for %s"
                % (e.args[0], method))

        self._pending_out[seqid] = call
        call.future.add_done_callback(
            lambda _f, s=seqid: self._pending_out.pop(s, None))
        # Make sure an exception is always "retrieved" even when the handler
        # that spawned the call gets cancelled before it can await. A real
        # waiter still receives the exception normally; this only silences
        # the event loop's "exception never retrieved" warning.
        call.future.add_done_callback(self._consume_future_exception)
        try:
            await self._send_message(method, TMessageType.CALL, seqid,
                                     args_obj)
        except Exception as exc:
            self._pending_out.pop(seqid, None)
            call.detach()
            await self._fail_transport(exc)
            raise SessionClosedError(
                "failed to send request: %s" % exc) from exc
        return call

    async def call(self, method, *args, **kwargs):
        """Invoke *method* on the peer and return its decoded result."""
        call = await self.begin_call(method, *args, **kwargs)
        task = asyncio.current_task()
        # A session.call() running in its own task (the common
        # ``create_task(session.call(...))`` pattern inside a handler) is not
        # one of our inbound handler tasks. Attach a result-retrieving
        # callback so that if nobody awaits the wrapping task, its exception
        # is still consumed and the event loop never logs an orphan. We never
        # cancel these tasks ourselves: the awaited call future settles on
        # its own (normal reply, revoke or session teardown) and the task
        # finishes naturally.
        if (task is not None and task not in self._handler_tasks
                and task not in self._orphan_tasks):
            self._orphan_tasks.add(task)
            task.add_done_callback(self._orphan_tasks.discard)
            task.add_done_callback(self._retrieve_task_result)
        return await call.future

    @staticmethod
    def _consume_future_exception(future):
        if not future.cancelled():
            future.exception()

    @staticmethod
    def _retrieve_task_result(task):
        """Consume a task's outcome so the event loop never logs it."""
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            logger.debug("orphan call task ended with %r", exc)

    # ------------------------------------------------------------------ #
    # Inbound calls
    # ------------------------------------------------------------------ #

    async def _dispatch_call(self, name, seqid, reader):
        # Fully validate the frame (including unknown fields) before any
        # handler code runs.
        if name not in self._local_service.thrift_services:
            try:
                self._skip_whole_struct(reader)
            except TProtocolException as exc:
                self._report_protocol_error("bad request args", exc,
                                            context={"method": name})
                await self._send_protocol_exception(name, seqid, exc)
                return
            await self._send_application_exception(
                name, seqid,
                TApplicationException(
                    TApplicationException.UNKNOWN_METHOD,
                    "unknown method %r" % name))
            return

        args_cls = getattr(self._local_service, name + "_args")
        try:
            args_obj = args_cls()
            read_body_struct(reader, args_obj)
        except TProtocolException as exc:
            self._report_protocol_error("bad request args", exc,
                                        context={"method": name,
                                                 "seqid": seqid})
            await self._send_protocol_exception(name, seqid, exc)
            return

        if seqid in self._pending_in:
            exc = TProtocolException(
                TProtocolException.INVALID_DATA,
                "duplicate inbound seqid %d for method %r" % (seqid, name))
            self._report_protocol_error("duplicate seqid", exc)
            await self._send_protocol_exception(name, seqid, exc)
            return

        call = RPCCall(IN, seqid, name, self._local_service)
        # Inbound call futures are not awaited by application code (the
        # handler produces a wire reply instead), so always consume any
        # exception that lands on them, e.g. a teardown SessionClosedError.
        call.future.add_done_callback(self._consume_future_exception)
        self._pending_in[seqid] = call
        task = self._loop.create_task(self._run_handler(call, args_obj))
        call.task = task
        task._bidi_call = call
        self._handler_tasks.add(task)
        task.add_done_callback(self._handler_tasks.discard)
        task.add_done_callback(
            lambda _t, s=seqid: self._pending_in.pop(s, None))
        # Guarantee an ack whenever a revoked inbound call's task reaches a
        # terminal state. This must not rely solely on the handler's finally
        # block: a task cancelled before it ever starts never runs its
        # coroutine body or finally. _ack_inbound_cancel is idempotent.
        task.add_done_callback(self._on_inbound_task_done)

    def _on_inbound_task_done(self, task):
        # Find the call whose task just finished.
        call = getattr(task, "_bidi_call", None)
        if call is None:
            return
        if call.is_cancel_requested() and not call._ack_sent:
            self._spawn(self._ack_inbound_cancel(call))

    @staticmethod
    def _skip_whole_struct(reader):
        while True:
            f_type, _fid = read_field_begin(reader)
            if f_type == 0:  # TType.STOP
                break
            skip(reader, f_type)
        reader.read_all_consumed()

    async def _run_handler(self, call, args_obj):
        api_args = [item[1] for item in args_obj.thrift_spec.values()]
        result_cls = getattr(self._local_service, call.method + "_result")
        with enter_call(call):
            try:
                handler = getattr(self._handler, call.method)
                result = await handler(
                    *(args_obj.__dict__[k] for k in api_args))
            except asyncio.CancelledError:
                # Revoked. Any async cleanup lived in handler finally blocks
                # and has already completed by the time this is raised here.
                call.state = CallState.CANCELLED
                raise
            except Exception as exc:
                if call.is_cancel_requested():
                    call.state = CallState.CANCELLED
                elif self._is_declared_exception(exc, result_cls):
                    await self._send_declared_exception(
                        call, result_cls, exc)
                else:
                    await self._send_application_exception(
                        call.method, call.seqid,
                        TApplicationException(
                            TApplicationException.INTERNAL_ERROR,
                            "%s: %s" % (type(exc).__name__, exc)))
            else:
                if call.is_cancel_requested():
                    call.state = CallState.CANCELLED
                elif not getattr(result_cls, "oneway", False):
                    result_obj = result_cls()
                    result_obj.success = result
                    await self._safe_send_reply(call, result_obj)
            # The revocation ack is sent from the task's done callback
            # (_on_inbound_task_done), which also covers the case where the
            # task is cancelled before this coroutine ever starts.

    def _is_declared_exception(self, exc, result_cls):
        for spec in result_cls.thrift_spec.values():
            if spec[1] == "success":
                continue
            if isinstance(exc, spec[2]):
                return True
        return False

    async def _send_declared_exception(self, call, result_cls, exc):
        result_obj = result_cls()
        for spec in result_cls.thrift_spec.values():
            _ttype, name, exc_cls, *_ = spec
            if name != "success" and isinstance(exc, exc_cls):
                setattr(result_obj, name, exc)
                break
        await self._safe_send_reply(call, result_obj)

    async def _safe_send_reply(self, call, result_obj):
        # A revoked call never emits a normal reply; the cancellation
        # machinery owns its final outcome.
        if call.is_cancel_requested():
            return
        try:
            await self._send_message(call.method, TMessageType.REPLY,
                                     call.seqid, result_obj)
        except Exception as exc:
            await self._fail_transport(exc)

    async def _send_application_exception(self, name, seqid, exc):
        try:
            await self._send_message(name, TMessageType.EXCEPTION, seqid, exc)
        except Exception as send_exc:
            await self._fail_transport(send_exc)

    async def _send_protocol_exception(self, name, seqid, proto_exc):
        app_exc = TApplicationException(
            TApplicationException.PROTOCOL_ERROR,
            "protocol error: %s" % proto_exc)
        await self._send_application_exception(name, seqid, app_exc)

    # ------------------------------------------------------------------ #
    # Replies
    # ------------------------------------------------------------------ #

    def _dispatch_reply(self, name, msg_type, seqid, reader):
        call = self._pending_out.get(seqid)
        if call is None or call.method != name:
            # No matching waiter, or a seqid reused for a different method.
            # Drop it so a late reply can never reach an unrelated caller.
            self._report_protocol_error(
                "unowned reply",
                UnownedMessageError(
                    "reply for %r seqid=%d has no matching pending call"
                    % (name, seqid)),
                context={"method": name, "seqid": seqid})
            return

        if msg_type == TMessageType.EXCEPTION:
            try:
                exc = TApplicationException()
                read_body_struct(reader, exc)
            except TProtocolException as proto_exc:
                self._fail_reply_protocol(call, proto_exc)
                return
            call.settle(CallState.NORMAL, exc)
            return

        result_cls = getattr(call.service, name + "_result")
        try:
            result_obj = result_cls()
            read_body_struct(reader, result_obj)
        except TProtocolException as proto_exc:
            self._fail_reply_protocol(call, proto_exc)
            return
        call.settle(CallState.NORMAL, self._extract_result(result_obj))

    def _fail_reply_protocol(self, call, proto_exc):
        self._report_protocol_error("bad reply", proto_exc,
                                    context={"method": call.method,
                                             "seqid": call.seqid})
        # Only this waiter fails; the session keeps serving other calls.
        call.settle(CallState.FAILED, proto_exc)

    @staticmethod
    def _extract_result(result_obj):
        """Turn a decoded result struct into a value or an exception object.

        Exceptions are *returned*, not raised: this runs on the reader task,
        so raising here would tear down the whole session. :meth:`RPCCall.settle`
        delivers a returned exception to the single waiting caller via
        ``set_exception``.
        """
        if hasattr(result_obj, "success") and result_obj.success is not None:
            return result_obj.success
        if len(result_obj.thrift_spec) == 0:
            return None
        for key, value in result_obj.__dict__.items():
            if key != "success" and value:
                return value
        if hasattr(result_obj, "success"):
            return TApplicationException(
                TApplicationException.MISSING_RESULT)
        return None

    # ------------------------------------------------------------------ #
    # Control frames / cancellation
    # ------------------------------------------------------------------ #

    async def _dispatch_control(self, reader):
        try:
            msg = self._control.ControlMessage()
            read_body_struct(reader, msg)
        except TProtocolException as exc:
            self._report_protocol_error("bad control frame", exc)
            return

        if msg.kind == CONTROL_CANCEL:
            await self._handle_remote_cancel(msg)
        elif msg.kind == CONTROL_CANCEL_ACK:
            self._handle_remote_ack(msg)
        else:
            self._report_protocol_error(
                "control",
                TProtocolException(
                    TProtocolException.INVALID_DATA,
                    "unknown control kind %r" % (msg.kind,)))

    async def _send_control(self, kind, target_seqid, reason=None):
        msg = self._control.ControlMessage(
            kind=kind, target_seqid=target_seqid, reason=reason)
        self._seq_ctrl += 1
        await self._send_message(CONTROL_METHOD, TMessageType.ONEWAY,
                                 self._seq_ctrl, msg)

    async def _handle_remote_cancel(self, msg):
        target = self._pending_in.get(msg.target_seqid)
        if target is None:
            # Unknown or already fully removed (handler finished and entry
            # was discarded): ack immediately so the peer never waits.
            await self._safe_send_ack(msg.target_seqid)
            return
        if not target.request_cancel(
                "peer revoke: %s" % msg.reason):
            # Duplicate CANCEL while still draining; the first request owns
            # the ack.
            return

        # Recursively revoke outbound calls spawned by this subtree.
        for child in list(target.iter_subtree()):
            if child.direction != OUT or child.is_cancel_requested():
                continue
            child.request_cancel("parent call revoked")
            child.cancel_frame_sent = True
            self._cancel_waits[child.seqid] = asyncio.Event()
            try:
                await self._send_control(
                    CONTROL_CANCEL, child.seqid,
                    "parent call %d revoked" % target.seqid)
            except Exception as exc:
                await self._fail_transport(exc)
                return

        task = target.task
        if task is None or task.done():
            # The handler already completed (its finally block ran before the
            # cancel arrived, so it cannot send the ack anymore). Drain any
            # outbound subtree waits and acknowledge right here.
            await self._ack_inbound_cancel(target)
        else:
            # Interrupt the running handler; its finally block performs the
            # asynchronous cleanup and then sends the ack.
            task.cancel()

    def _handle_remote_ack(self, msg):
        event = self._cancel_waits.pop(msg.target_seqid, None)
        if event is None:
            self._report_protocol_error(
                "control ack",
                UnownedMessageError(
                    "cancel ack for unknown outbound seqid %d"
                    % msg.target_seqid))
            return
        event.set()
    async def _safe_send_ack(self, target_seqid):
        try:
            await self._send_control(CONTROL_CANCEL_ACK, target_seqid)
        except Exception as exc:
            await self._fail_transport(exc)

    async def _ack_inbound_cancel(self, call):
        if call._ack_sent:
            return
        call._ack_sent = True
        # Wait for outbound children of this subtree to be acked first:
        # the ack means the whole distributed subtree has drained.
        for child in list(call.iter_subtree()):
            event = self._cancel_waits.get(child.seqid) if \
                child.direction == OUT else None
            if event is not None:
                await event.wait()
        await self._safe_send_ack(call.seqid)

    async def cancel(self, call, reason="cancelled by originator"):
        """Revoke an in-flight outbound *call* and await confirmation.

        Confirmation is produced only after every handler in the call's
        subtree, on both endpoints, has exited and its asynchronous cleanup
        finished. A broken connection raises :class:`SessionClosedError`
        rather than reporting the revocation as confirmed.
        """
        if self._closed:
            raise SessionClosedError(
                "session closed before cancellation could be confirmed")
        if call.direction != OUT:
            raise ValueError("cancel() takes an outbound call handle")
        if call.future.done() and not call.is_cancel_requested():
            # Completed normally before revocation: nothing to undo.
            if call.future.exception() is not None:
                _raise(call.future.exception())
            return call.future.result()

        call.request_cancel(reason)

        # Propagate through the whole local subtree. The root outbound call
        # itself is an inbound call at the peer, so it also needs a CANCEL
        # frame; every outbound child is inbound somewhere deeper.
        for child in list(call.iter_subtree()):
            if child is not call:
                child.request_cancel("parent call revoked")
            if child.direction == OUT and not child.cancel_frame_sent:
                child.cancel_frame_sent = True
                self._cancel_waits[child.seqid] = asyncio.Event()
                try:
                    await self._send_control(
                        CONTROL_CANCEL, child.seqid, reason)
                except Exception as exc:
                    raise SessionClosedError(
                        "failed to send cancel: %s" % exc) from exc

        for task in call.handler_tasks():
            task.cancel()

        await self._wait_subtree_drain(call)

        if self._closed:
            raise SessionClosedError(
                "connection lost before cancellation was confirmed")
        # The originator gets exactly one terminal outcome: the cancellation.
        call.settle(CallState.CANCELLED, call.cancelled_exception())

    async def _wait_subtree_drain(self, root):
        # Local handler tasks...
        tasks = root.handler_tasks()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        # ...and every remote-side subtree, confirmed via CANCEL_ACK. Use
        # .get() defensively: an ack may already have arrived and removed
        # its entry before we get here.
        events = [event for c in root.iter_subtree()
                  if c.direction == OUT and c.cancel_frame_sent
                  for event in [self._cancel_waits.get(c.seqid)]
                  if event is not None]
        if events:
            await asyncio.gather(*(e.wait() for e in events))

    # ------------------------------------------------------------------ #
    # Shutdown
    # ------------------------------------------------------------------ #

    async def _fail_transport(self, exc):
        if self._closed:
            return
        self._close_reason = exc
        await self._shutdown()

    async def _shutdown(self):
        if self._closed:
            return
        self._closed = True
        reason = self._close_reason or SessionClosedError("session closed")
        self._report_fatal(reason)

        try:
            self._writer.close()
        except Exception:
            pass
        closer = getattr(self._writer, "wait_closed", None)
        if closer is not None:
            with contextlib.suppress(Exception):
                await closer()

        # Fail every outstanding waiter; a disconnect is never a confirmed
        # cancellation.
        for mapping in (self._pending_out, self._pending_in):
            for seqid in list(mapping):
                call = mapping.pop(seqid)
                call.settle(
                    CallState.ABANDONED,
                    SessionClosedError("session terminated: %s" % reason))
        for event in self._cancel_waits.values():
            event.set()
        self._cancel_waits.clear()

        for task in list(self._handler_tasks):
            task.cancel()
        # Standalone call tasks are NOT cancelled here: their awaited call
        # futures were just settled above, so they finish on their own and
        # their result-retrieving callbacks consume any exception.

        if self._on_close is not None:
            with contextlib.suppress(Exception):
                res = self._on_close(self)
                if asyncio.iscoroutine(res):
                    await res
        self._close_event.set()

    async def aclose(self):
        """Gracefully stop the session and release the transport."""
        if self._closed:
            await self._close_event.wait()
            return
        if self._reader_task is not None:
            self._reader_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._reader_task
        await self._shutdown()


def _current_outbound_parent():
    # A call issued from a handler is nested under that handler's inbound
    # call; a call issued outside any handler has no parent.
    from .calls import current_call
    return current_call()


def bind_session(handler, session):
    """Give *handler* a reference to its :class:`RPCSession`.

    Handlers call back into the peer through the session, so they need a
    handle to it. Supports an async/sync ``set_session`` hook or a plain
    ``session`` attribute.
    """
    setter = getattr(handler, "set_session", None)
    if callable(setter):
        result = setter(session)
        if asyncio.iscoroutine(result):
            asyncio.get_event_loop().create_task(result)
        return
    try:
        handler.session = session
    except (AttributeError, TypeError):
        pass
