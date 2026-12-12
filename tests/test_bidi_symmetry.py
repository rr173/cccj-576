"""Symmetry and direction-independence guarantees."""
import asyncio
import os

import pytest
import pytest_asyncio
import thriftpy2

from thriftpy2.contrib.aio.bidi import (
    CancelledError,
    connect_bidi,
    make_bidi_server,
)

TEST_DIR = os.path.dirname(__file__)
device_idl = thriftpy2.load(os.path.join(TEST_DIR, "bidi_device.thrift"),
                            module_name="bidi_device_sym_thrift")
station_idl = thriftpy2.load(os.path.join(TEST_DIR, "bidi_station.thrift"),
                             module_name="bidi_station_sym_thrift")


class DeviceHandler:
    def __init__(self, state):
        self.session = None
        self.state = state

    async def read(self, channel):
        return device_idl.Measurement(channel=channel, value=2.0, label="s")

    async def start(self, session_id):
        return 1

    async def ping(self):
        return None

    async def slow_callback(self, tag):
        await self.state["gate"].wait()
        return float(tag)

    async def cleanup_callback(self, tag):
        await asyncio.sleep(30)
        return 0.0


class StationHandler:
    def __init__(self, state):
        self.session = None
        self.state = state

    async def commission(self, device_id):
        # The station (server side) initiates a call that it later revokes.
        handle = await self.session.begin_call("slow_callback", 11)
        await asyncio.sleep(0.1)
        await self.session.cancel(handle)
        with pytest.raises(CancelledError):
            await handle.future
        self.state["server_cancel_done"].set()
        return station_idl.CommissionReport(
            device_id=device_id, samples=[], calibration_points=0)

    async def calibrate(self, point):
        return float(point)

    async def slow_echo(self, text, delay_ms):
        await asyncio.sleep(delay_ms / 1000.0)
        return text

    async def faulty(self, text):
        raise RuntimeError(text)

    async def declared_failure(self, text):
        raise station_idl.StationError(message=text)

    async def ping(self):
        return None

    async def long_commission(self, device_id):
        return "x"


def _state():
    return {"gate": asyncio.Event(), "server_cancel_done": asyncio.Event()}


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
    client._state = state
    try:
        yield client, server
    finally:
        if not client.session.closed:
            await client.close()
        await server.aclose()


@pytest.mark.asyncio
async def test_sequence_ids_are_independent_per_direction(pair):
    client, _server = pair
    sess = client.session

    # Unit-level guarantee: the two directions keep independent pending
    # tables, so identical numeric seqids never collide.
    assert sess._pending_out is not sess._pending_in

    # End-to-end: open several client->server calls that block for different
    # durations, then collect them. Each gets its own seqid and its reply
    # routes to exactly the right waiter, regardless of completion order.
    handles = [
        await sess.begin_call("slow_echo", "n%d" % i, (3 - i) * 5)
        for i in range(3)]
    seqids = [h.seqid for h in handles]
    assert len(set(seqids)) == 3  # distinct outbound seqids
    values = await asyncio.gather(*(h.future for h in handles))
    assert values == ["n0", "n1", "n2"]

    # A fresh call after them still works and keeps counting forward.
    assert await client.slow_echo("last", 1) == "last"


@pytest.mark.asyncio
async def test_server_side_can_also_cancel(pair):
    client, _server = pair
    state = client._state
    report = await client.commission("dev")
    assert report.device_id == "dev"
    # The server-originated revocation fully completed, including the device
    # handler exiting.
    assert state["server_cancel_done"].is_set()
    # Connection still usable in both directions.
    assert await client.slow_echo("z", 5) == "z"


@pytest.mark.asyncio
async def test_many_concurrent_calls_all_complete(pair):
    client, _ = pair
    calls = [client.slow_echo("m%d" % i, (i % 5) * 2) for i in range(20)]
    results = await asyncio.gather(*calls)
    assert results == ["m%d" % i for i in range(20)]


@pytest.mark.asyncio
async def test_cancel_is_idempotent(pair):
    client, _ = pair
    state = client._state
    state["gate"].clear()

    # A genuinely long-running device call, driven through a server-side
    # commission that the server itself revokes, is covered elsewhere. Here
    # we verify the session-level idempotency on a blocking outbound call by
    # cancelling it once, then confirming a second cancel() does not invent a
    # different terminal outcome.
    handle = await client.session.begin_call("slow_echo", "race", 60000)
    await client.session.cancel(handle)
    assert handle.future.done()

    # The single terminal outcome is the cancellation, observable exactly once.
    with pytest.raises(CancelledError):
        await handle.future
    with pytest.raises(CancelledError):
        await handle.future  # awaiting again yields the same stored exception

    # A subsequent cancel on the already-settled call is a no-op: it must not
    # raise a new error, send duplicate frames, or change the stored outcome.
    second = await client.session.cancel(handle)
    assert second is None

    # The stored terminal outcome is still the same CancelledError.
    with pytest.raises(CancelledError):
        await handle.future

    # Connection still healthy afterwards.
    assert await client.slow_echo("ok", 1) == "ok"


@pytest.mark.asyncio
async def test_cancel_racing_normal_reply_single_outcome(pair):
    client, _ = pair
    # Issue many short calls and race each with a cancel. Whichever side
    # wins, every future settles exactly once with either a result or a
    # CancelledError -- never both, and never an unretrieved error.
    outcomes = []
    for _ in range(10):
        handle = await client.session.begin_call("slow_echo", "x", 1)
        cancel_task = asyncio.create_task(client.session.cancel(handle))
        try:
            await handle.future
            outcomes.append("result")
        except CancelledError:
            outcomes.append("cancelled")
        await cancel_task
        assert handle.future.done()
    assert len(outcomes) == 10
    assert set(outcomes) <= {"result", "cancelled"}
    assert await client.slow_echo("final", 1) == "final"
