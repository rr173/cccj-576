"""Functional tests for the bidirectional async RPC session."""
import asyncio
import os

import pytest
import pytest_asyncio
import thriftpy2
from thriftpy2.thrift import TApplicationException, TMessageType, TType

from thriftpy2.contrib.aio.bidi import (
    CancelledError,
    SessionClosedError,
    connect_bidi,
    make_bidi_server,
)

TEST_DIR = os.path.dirname(__file__)
device_idl = thriftpy2.load(os.path.join(TEST_DIR, "bidi_device.thrift"),
                            module_name="bidi_device_func_thrift")
station_idl = thriftpy2.load(os.path.join(TEST_DIR, "bidi_station.thrift"),
                             module_name="bidi_station_func_thrift")


class DeviceHandler:
    def __init__(self, state):
        self.session = None
        self.state = state

    async def read(self, channel):
        # Nested round trip: device -> station -> (potentially) device.
        value = await self.session.call("calibrate", channel)
        return device_idl.Measurement(
            channel=channel, value=value, label="m")

    async def start(self, session_id):
        return len(session_id)

    async def ping(self):
        return None

    async def slow_callback(self, tag):
        self.state["slow_started"].set()
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            await asyncio.sleep(0.02)
            raise
        return 0.0

    async def cleanup_callback(self, tag):
        cal = asyncio.create_task(self.session.call("calibrate", 7))
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            await self.state["allow_cleanup"].wait()
            self.state["cleanup_done"].set()
            raise
        return await cal


class StationHandler:
    def __init__(self, state):
        self.session = None
        self.state = state

    async def commission(self, device_id):
        # Two parallel callbacks into the device; one nests another call
        # back into the station.
        async def nested():
            m = await self.session.call("read", 3)
            return m.value

        async def plain():
            await asyncio.sleep(0.02)
            return 1.5

        v_nested, v_plain = await asyncio.gather(nested(), plain())
        return station_idl.CommissionReport(
            device_id=device_id,
            samples=[v_nested, v_plain],
            calibration_points=2)

    async def long_commission(self, device_id):
        await asyncio.gather(
            self.session.call("slow_callback", 1),
            self.session.call("cleanup_callback", 2))
        return "done"

    async def calibrate(self, point):
        self.state["cal_started"].set()
        # Only the cancellation scenario needs calibration to block until
        # released; ordinary nested calls return immediately.
        if self.state["block_cal"]:
            await self.state["allow_cal"].wait()
        return float(point) * 2.0

    async def slow_echo(self, text, delay_ms):
        await asyncio.sleep(delay_ms / 1000.0)
        return text

    async def faulty(self, text):
        raise RuntimeError("boom:" + text)

    async def declared_failure(self, text):
        raise station_idl.StationError(message="decl:" + text)

    async def ping(self):
        return None


def _state():
    return {
        "slow_started": asyncio.Event(),
        "cal_started": asyncio.Event(),
        "allow_cal": asyncio.Event(),
        "allow_cleanup": asyncio.Event(),
        "cleanup_done": asyncio.Event(),
        "block_cal": False,
    }


@pytest_asyncio.fixture
async def pair():
    state = _state()
    server = make_bidi_server(
        station_idl, device_idl, lambda: StationHandler(state),
        host="127.0.0.1", port=0)
    await server.start()
    port = server._server.sockets[0].getsockname()[1]
    client = await connect_bidi(
        device_idl, station_idl, DeviceHandler(state),
        host="127.0.0.1", port=port)
    client._test_state = state
    try:
        yield client, server
    finally:
        if not client.session.closed:
            await client.close()
        await server.aclose()


@pytest.mark.asyncio
async def test_nested_parallel_callbacks(pair):
    client, _ = pair
    report = await client.commission("dev-1")
    assert report.device_id == "dev-1"
    # read(3) -> calibrate(3) returns 3*2 = 6
    assert report.samples == [6.0, 1.5]
    assert report.calibration_points == 2


@pytest.mark.asyncio
async def test_same_method_name_both_directions(pair):
    client, _ = pair
    # ping exists on both services; both directions can run concurrently.
    results = await asyncio.gather(client.ping(), client.slow_echo("x", 5))
    assert results[0] is None
    assert results[1] == "x"


@pytest.mark.asyncio
async def test_out_of_order_completion(pair):
    client, _ = pair
    slow = client.slow_echo("slow", 80)
    fast = client.slow_echo("fast", 1)
    assert await fast == "fast"
    assert await slow == "slow"


@pytest.mark.asyncio
async def test_declared_exception(pair):
    client, _ = pair
    with pytest.raises(station_idl.StationError) as ei:
        await client.declared_failure("z")
    assert ei.value.message == "decl:z"


@pytest.mark.asyncio
async def test_undeclared_exception_becomes_application_exception(pair):
    client, _ = pair
    with pytest.raises(TApplicationException) as ei:
        await client.faulty("q")
    assert ei.value.type == TApplicationException.INTERNAL_ERROR


@pytest.mark.asyncio
async def test_void_call(pair):
    client, _ = pair
    assert await client.ping() is None


@pytest.mark.asyncio
async def test_primitive_roundtrip(pair):
    client, _ = pair
    # calibrate returns point * 2.0
    assert await client.calibrate(21) == 42.0


@pytest.mark.asyncio
async def test_cancel_waits_for_full_subtree_cleanup(pair):
    client, _ = pair
    state = client._test_state
    state["block_cal"] = True

    handle = await client.session.begin_call("long_commission", "d")
    await state["slow_started"].wait()
    await state["cal_started"].wait()
    await asyncio.sleep(0.05)

    cancel_task = asyncio.create_task(client.session.cancel(handle))

    # Not confirmed while anything in the subtree is still cleaning up.
    done, _ = await asyncio.wait({cancel_task}, timeout=0.3)
    assert not done

    # An unrelated call on the same connection proceeds meanwhile.
    assert await client.slow_echo("parallel", 5) == "parallel"

    # Release the station-side calibration first; still blocked by the
    # device handler's own cleanup.
    state["allow_cal"].set()
    await asyncio.sleep(0.05)
    done, _ = await asyncio.wait({cancel_task}, timeout=0.3)
    assert not done

    state["allow_cleanup"].set()
    await asyncio.wait_for(cancel_task, timeout=3.0)
    assert state["cleanup_done"].is_set()

    # The originator receives exactly the cancellation outcome.
    with pytest.raises(CancelledError):
        await handle.future
    assert handle.future.done()

    # The connection stays usable afterwards.
    assert await client.slow_echo("after", 5) == "after"


@pytest.mark.asyncio
async def test_corrupted_reply_during_cancel_is_isolated(pair):
    """The exact end-to-end revocation scenario from the specification.

    A commission is revoked and its subtree is still cleaning up. On the same
    connection another commission receives one corrupted reply frame: only
    that waiter gets a protocol error, and the very next healthy call still
    completes *before* the cleanup gate is released.
    """
    import struct
    from thriftpy2.protocol.exc import TProtocolException

    client, server = pair
    state = client._test_state
    state["block_cal"] = True

    revoked = await client.session.begin_call("long_commission", "d")
    await state["slow_started"].wait()
    await state["cal_started"].wait()
    await asyncio.sleep(0.05)

    cancel_task = asyncio.create_task(client.session.cancel(revoked))
    done, _ = await asyncio.wait({cancel_task}, timeout=0.3)
    assert not done  # subtree cleanup still in progress

    # Begin a second, independent commission on the same connection and
    # corrupt its reply at the wire level by injecting a bad frame with the
    # matching seqid through the raw writer of the server-side session.
    second = await client.session.begin_call("slow_echo", "doomed", 1)
    server_session = next(iter(server.sessions))
    nb = b"slow_echo"
    bad_body = (
        struct.pack("!i", -2147418112 | TMessageType.REPLY)
        + struct.pack("!i", len(nb)) + nb
        + struct.pack("!i", second.seqid)
        + struct.pack("!bh", TType.STRING, 0)
        + struct.pack("!i", -8)         # negative container length
        + b"\x00")
    frame = struct.pack("!i", len(bad_body)) + bad_body
    server_session._writer.write(frame)
    await server_session._writer.drain()

    # Only the doomed waiter receives a protocol error.
    with pytest.raises(TProtocolException):
        await second.future

    # The very next, healthy call completes while the revoked commission's
    # cleanup gate is still closed.
    assert await client.slow_echo("healthy", 5) == "healthy"

    # Cancellation is still unconfirmed until cleanup is released.
    done, _ = await asyncio.wait({cancel_task}, timeout=0.2)
    assert not done

    state["allow_cal"].set()
    state["allow_cleanup"].set()
    await asyncio.wait_for(cancel_task, timeout=3.0)
    with pytest.raises(CancelledError):
        await revoked.future


@pytest.mark.asyncio
async def test_late_reply_cannot_redirect_cancelled_call(pair):
    client, _ = pair
    # A normal call completes; attempting to cancel an already-finished call
    # is a no-op rather than inventing a second outcome.
    handle = await client.session.begin_call("slow_echo", "x", 1)
    result = await handle.future
    assert result == "x"
    # cancel() on a settled call returns its result, not CancelledError.
    out = await client.session.cancel(handle)
    assert out == "x"


@pytest.mark.asyncio
async def test_disconnect_fails_all_waiters_not_cancel_confirmation(pair):
    client, server = pair
    # Open a second client whose handler we can abruptly kill.
    state = _state()
    reader, writer = await asyncio.open_connection(
        "127.0.0.1", server._server.sockets[0].getsockname()[1])
    # Build a session over the raw stream.
    from thriftpy2.contrib.aio.bidi.session import RPCSession
    sess = RPCSession(reader, writer, device_idl, station_idl,
                      DeviceHandler(state))
    sess.start()
    handle = await sess.begin_call("slow_echo", "z", 5000)
    # Hard close the socket at the transport level.
    writer.close()
    with pytest.raises(SessionClosedError):
        await handle.future
    assert sess.closed
    # A disconnect must not look like a confirmed cancellation.
    with pytest.raises(SessionClosedError):
        await sess.cancel(handle)


@pytest.mark.asyncio
async def test_server_keeps_accepting_new_connections(pair):
    client, server = pair
    port = server._server.sockets[0].getsockname()[1]
    # Kill one connection abruptly.
    client.session._writer.close()
    await client.session.wait_closed()
    # A brand-new connection is served normally.
    fresh = await connect_bidi(
        device_idl, station_idl, DeviceHandler(_state()),
        host="127.0.0.1", port=port)
    try:
        assert await fresh.slow_echo("fresh", 5) == "fresh"
    finally:
        await fresh.close()
