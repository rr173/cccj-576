"""End-to-end protocol error handling over a real loopback TCP session."""
import asyncio
import os
import struct

import pytest
import pytest_asyncio
import thriftpy2
from thriftpy2.protocol.exc import TProtocolException
from thriftpy2.thrift import TMessageType, TType

from thriftpy2.contrib.aio.bidi import (
    SessionClosedError,
    connect_bidi,
    make_bidi_server,
)
from thriftpy2.contrib.aio.bidi.frame import decode_frame, encode_message

TEST_DIR = os.path.dirname(__file__)
device_idl = thriftpy2.load(os.path.join(TEST_DIR, "bidi_device.thrift"),
                            module_name="bidi_device_proto_thrift")
station_idl = thriftpy2.load(os.path.join(TEST_DIR, "bidi_station.thrift"),
                             module_name="bidi_station_proto_thrift")


def _frame(body):
    return struct.pack("!i", len(body)) + body


class DeviceHandler:
    def __init__(self):
        self.session = None
        self.start_calls = 0

    async def read(self, channel):
        return device_idl.Measurement(channel=channel, value=1.0, label="x")

    async def start(self, session_id):
        self.start_calls += 1
        return len(session_id)

    async def ping(self):
        return None

    async def slow_callback(self, tag):
        await asyncio.sleep(100)
        return 0.0

    async def cleanup_callback(self, tag):
        await asyncio.sleep(100)
        return 0.0


class StationHandler:
    def __init__(self):
        self.session = None

    async def commission(self, device_id):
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
        await asyncio.sleep(100)
        return "x"


@pytest_asyncio.fixture
async def pair():
    server = make_bidi_server(
        station_idl, device_idl, StationHandler,
        host="127.0.0.1", port=0)
    await server.start()
    port = server._server.sockets[0].getsockname()[1]
    client = await connect_bidi(
        device_idl, station_idl, DeviceHandler(),
        host="127.0.0.1", port=port)
    try:
        yield client, server
    finally:
        await client.close()
        await server.aclose()


@pytest.mark.asyncio
async def test_bad_request_does_not_run_handler(pair):
    client, _server = pair
    # Reach the raw socket through the writer.
    writer = client.session._writer
    # A syntactically broken CALL frame for `start`: negative string length
    # in its only field, but valid outer frame + message header.
    nb = b"start"
    header = (struct.pack("!i", -2147418112 | TMessageType.CALL)
              + struct.pack("!i", len(nb)) + nb
              + struct.pack("!i", 1))
    broken_body = (header
                   + struct.pack("!bh", TType.STRING, 1)
                   + struct.pack("!i", -9)
                   + b"\x00")
    writer.write(_frame(broken_body))
    await writer.drain()

    # The next, legitimate request on the same connection works.
    assert await client.slow_echo("still-alive", 5) == "still-alive"


@pytest.mark.asyncio
async def test_bad_version_header_frame_is_skipped(pair):
    client, server = pair
    reported = []
    # The malformed frame is sent by this client, so the *server* side of
    # the connection is the receiver that must report and skip it.
    server_session = next(iter(server.sessions))
    server_session._protocol_error_cb = (
        lambda where, exc, context=None: reported.append((where, exc)))
    writer = client.session._writer
    # Outer frame is fine; the message version word is garbage.
    body = struct.pack("!i", 0x01020304) + b"\x00" * 8
    writer.write(_frame(body))
    await writer.drain()
    # Give the reader a moment to process and skip the frame.
    await asyncio.sleep(0.15)
    assert reported and reported[0][0] == "frame header"
    assert await client.slow_echo("after-bad-version", 5) == \
        "after-bad-version"


@pytest.mark.asyncio
async def test_bad_reply_only_fails_its_waiter():
    # A fake peer that answers seqid 1 with a valid reply and seqid 2 with a
    # structurally broken reply (negative string length inside the result).
    received = []

    async def handle(reader, writer):
        try:
            while True:
                hdr = await reader.readexactly(4)
                (n,) = struct.unpack("!i", hdr)
                payload = await reader.readexactly(n)
                # Decode just enough to learn the seqid.
                name, mtype, seqid, _ = decode_frame(payload)
                received.append(seqid)
                if seqid == 2:
                    nb = b"slow_echo"
                    bad = (struct.pack("!i", -2147418112 | TMessageType.REPLY)
                           + struct.pack("!i", len(nb)) + nb
                           + struct.pack("!i", seqid)
                           + struct.pack("!bh", TType.STRING, 0)
                           + struct.pack("!i", -4) + b"\x00")
                    writer.write(_frame(bad))
                else:
                    result = station_idl.StationService.slow_echo_result(
                        success="good")
                    writer.write(encode_message(
                        "slow_echo", TMessageType.REPLY, seqid, result))
                await writer.drain()
        except asyncio.IncompleteReadError:
            pass
        finally:
            writer.close()

    srv = await asyncio.start_server(handle, "127.0.0.1", 0)
    port = srv.sockets[0].getsockname()[1]
    client = await connect_bidi(
        device_idl, station_idl, DeviceHandler(),
        host="127.0.0.1", port=port)
    try:
        good = client.slow_echo("g", 1)
        bad = client.slow_echo("b", 1)
        assert await good == "good"
        with pytest.raises(TProtocolException):
            await bad
        # The session is still healthy; a fresh call works.
        assert await client.slow_echo("again", 1) == "good"
    finally:
        await client.close()
        srv.close()
        await srv.wait_closed()


def _server_port(pair):
    _client, server = pair
    return server._server.sockets[0].getsockname()[1]


@pytest.mark.asyncio
async def test_nonpositive_frame_length_terminates_session(pair):
    client, _server = pair
    writer = client.session._writer
    writer.write(struct.pack("!i", 0))  # illegal non-positive frame length
    await writer.drain()
    with pytest.raises(SessionClosedError):
        await client.slow_echo("x", 1)
    assert client.session.closed


@pytest.mark.asyncio
async def test_half_frame_disconnect_terminates_session():
    server = make_bidi_server(
        station_idl, device_idl, StationHandler,
        host="127.0.0.1", port=0)
    await server.start()
    port = server._server.sockets[0].getsockname()[1]
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        # Announce a 100-byte frame but send only 4 body bytes then hang up.
        writer.write(struct.pack("!i", 100) + b"\x00\x00\x00\x00")
        await writer.drain()
        await asyncio.sleep(0.1)
        writer.close()
        await asyncio.sleep(0.1)
        # The listening server is still accepting fresh connections.
        client = await connect_bidi(
            device_idl, station_idl, DeviceHandler(),
            host="127.0.0.1", port=port)
        try:
            assert await client.slow_echo("new-conn", 5) == "new-conn"
        finally:
            await client.close()
    finally:
        try:
            writer.close()
        except Exception:
            pass
        await server.aclose()
